using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using Serilog;

namespace NineChronicles.Snapshot.GcPipeline
{
    /// <summary>
    /// BFS por nível sobre o grafo CSR — mesmo algoritmo do <c>bfs_from_ordinals</c> do Rust:
    /// a fronteira é ordenada por ordinal a cada nível (localidade de cache) e o conjunto de
    /// vivos é um bitset de 64 bits por palavra, sem <see cref="System.Collections.BitArray"/>.
    /// </summary>
    public static class GcScanBfs
    {
        /// <summary>
        /// Marca os nós alcançáveis a partir das raízes. Devolve a contagem de vivos e, em
        /// <paramref name="levels"/>, o número de níveis percorridos.
        /// </summary>
        public static long Run(
            ReadOnlySpan<long> offsets,
            ReadOnlySpan<int> edges,
            IReadOnlyList<int> rootOrdinals,
            LiveSet live,
            ILogger logger,
            out int levels)
        {
            long[] words = live.Words;
            var frontier = new List<int>();
            foreach (int ordinal in rootOrdinals)
            {
                if (Claim(words, ordinal))
                {
                    frontier.Add(ordinal);
                }
            }

            long liveCount = frontier.Count;
            levels = 0;
            var next = new List<int>();

            while (frontier.Count > 0)
            {
                var levelStart = Stopwatch.StartNew();
                levels++;

                // Ordinais próximos juntos: melhor localidade de cache no grafo e no bitset.
                frontier.Sort();
                int size = frontier.Count;
                next.Clear();

                foreach (int ordinal in frontier)
                {
                    int start = (int)offsets[ordinal];
                    int end = (int)offsets[ordinal + 1];
                    for (int e = start; e < end; e++)
                    {
                        int child = edges[e];
                        if (Claim(words, child))
                        {
                            next.Add(child);
                        }
                    }
                }

                liveCount += next.Count;
                logger?.Information(
                    "✓ Nível {Level}: leu {Read:N0} nós | achou {New:N0} novos | {Live:N0} vivos | {Secs:F1}s",
                    levels, size, next.Count, liveCount, levelStart.Elapsed.TotalSeconds);

                (frontier, next) = (next, frontier);
            }

            return liveCount;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool Claim(long[] words, int ordinal)
        {
            long mask = 1L << (ordinal & 63);
            ref long word = ref words[ordinal >> 6];
            bool wasClear = (word & mask) == 0;
            word |= mask;
            return wasClear;
        }
    }
}
