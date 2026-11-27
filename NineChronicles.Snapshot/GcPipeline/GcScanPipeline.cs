using System;
using System.Collections;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Libplanet.Common;
using Libplanet.RocksDBStore;
using RocksDbSharp;
using Serilog;

namespace NineChronicles.Snapshot.GcPipeline
{
    /// <summary>
    /// Scan GC Pipeline (C#) — 3-Scan GC direto sobre RocksDB (zero arquivo temporário em disco).
    /// Espelha fielmente a arquitetura validada no Rust:
    ///   Varredura 1: Chaves ordenadas -> GcScanKeyIndex (12 B por chave em RAM nativa)
    ///   Varredura 2: Valores -> Grafo CSR (offsets + edges) + In-Memory Closure Check
    ///   BFS em RAM:  Marcação do LiveSet (1 bit por nó em BitArray)
    ///   Varredura 3: Poda direta copiando nós vivos com WriteBatch
    /// </summary>
    public sealed unsafe class GcScanPipeline : IDisposable
    {
        private readonly ILogger _logger;

        public GcScanPipeline(ILogger logger)
        {
            _logger = logger;
        }

        public GcResult RunScanGc(
            IEnumerable<HashDigest<SHA256>> stateRootHashes,
            string sourceStatesPath,
            string destStatesPath)
        {
            var result = new GcResult { Success = false };
            var overallStart = Stopwatch.StartNew();

            _logger.Information("⚡ Starting 3-Scan Direct GC Pipeline (Zero export file, in-memory CSR graph)");
            _logger.Information("   Source: {Source}", sourceStatesPath);
            _logger.Information("   Dest:   {Dest}", destStatesPath);

            using var index = new GcScanKeyIndex();

            // ═══════════════════════════════════════════════════════════════
            // VARREDURA 1: Coleta das chaves -> KeyIndex compacto (12 B / chave)
            // ═══════════════════════════════════════════════════════════════
            _logger.Information("🧹 [Varredura 1/3] Construindo KeyIndex compacto de 12 bytes...");
            var scan1Sw = Stopwatch.StartNew();

            var readOptions = new ReadOptions()
                .SetFillCache(false)
                .SetVerifyChecksums(false)
                .SetReadaheadSize(32 * 1024 * 1024);

            long totalKeys = 0;
            using (var srcDb = OpenReadOnlyDb(sourceStatesPath))
            using (var it = srcDb.NewIterator(readOptions: readOptions))
            {
                it.SeekToFirst();
                while (it.Valid())
                {
                    var keySpan = it.Key();
                    if (keySpan.Length == 32)
                    {
                        index.Push(keySpan);
                        totalKeys++;

                        if (totalKeys % 20_000_000 == 0)
                        {
                            _logger.Information("   [varredura 1: chaves] {Count:N0}M entradas indexadas...", totalKeys / 1_000_000);
                        }
                    }
                    it.Next();
                }
            }

            index.Finish();
            scan1Sw.Stop();
            result.Phase1Minutes = scan1Sw.Elapsed.TotalMinutes;
            result.TotalNodes = totalKeys;

            _logger.Information("   ✓ Varredura 1 concluída: {Count:N0} chaves indexadas em {Secs:F1}s (~{Ram:F2} GB RAM)",
                totalKeys, scan1Sw.Elapsed.TotalSeconds, (totalKeys * 12.0 + 67_108_864) / 1e9);

            if (totalKeys == 0)
            {
                result.ErrorMessage = "Nenhuma chave encontrada em states/";
                return result;
            }

            // ═══════════════════════════════════════════════════════════════
            // VARREDURA 2: Grafo CSR + In-Memory Closure Check
            // ═══════════════════════════════════════════════════════════════
            _logger.Information("🕸️ [Varredura 2/3] Construindo Grafo CSR em memória com parser Bencodex...");
            var scan2Sw = Stopwatch.StartNew();

            long* offsets = (long*)NativeMemory.Alloc((nuint)(totalKeys + 1), sizeof(long));
            offsets[0] = 0;

            // Estimativa de arestas: ~3.3 arestas por nó
            int initialEdgeCapacity = (int)Math.Min(totalKeys * 3, int.MaxValue / 4);
            int* edges = (int*)NativeMemory.Alloc((nuint)initialEdgeCapacity, sizeof(int));
            long edgeCapacity = initialEdgeCapacity;
            long edgeCount = 0;

            long seenOrdinal = 0;
            var childrenBuf = new List<Hash32>(32);

            Span<byte> childBytes = stackalloc byte[32];

            try
            {
                using (var srcDb = OpenReadOnlyDb(sourceStatesPath))
                using (var it = srcDb.NewIterator(readOptions: readOptions))
                {
                    it.SeekToFirst();
                    while (it.Valid())
                    {
                        var keySpan = it.Key();
                        if (keySpan.Length == 32)
                        {
                            var valSpan = it.Value();
                            childrenBuf.Clear();
                            var shape = GcScanNodeRefs.ExtractTrieRefs(valSpan, childrenBuf);

                            int edgeStartForNode = (int)edgeCount;

                            for (int i = 0; i < childrenBuf.Count; i++)
                            {
                                var childHash = childrenBuf[i];
                                childHash.CopyTo(childBytes);

                                if (GcScanNodeRefs.IsEmptyRootHash(childBytes))
                                {
                                    continue; // Conta vazia legítima do Libplanet
                                }

                                if (index.TryLookup(childBytes, out uint childOrd))
                                {
                                    if (edgeCount >= edgeCapacity)
                                    {
                                        long newCap = edgeCapacity + (edgeCapacity / 2);
                                        edges = (int*)NativeMemory.Realloc(edges, (nuint)(newCap * sizeof(int)));
                                        edgeCapacity = newCap;
                                    }

                                    edges[edgeCount++] = (int)childOrd;
                                }
                                else if (shape == NodeShape.Full || shape == NodeShape.Short)
                                {
                                    // Inconsistência fatal no trie estrutural detectada instantaneamente na RAM!
                                    throw new InvalidDataException(
                                        $"Inconsistência no Merkle Trie detectada na RAM: filho {Convert.ToHexString(childBytes)} " +
                                        $"referenciado pelo nó {Convert.ToHexString(keySpan)} (ordinal {seenOrdinal}, formato {shape}) não existe no banco!");
                                }
                            }

                            seenOrdinal++;
                            offsets[seenOrdinal] = edgeCount;

                            if (seenOrdinal % 20_000_000 == 0)
                            {
                                _logger.Information("   [varredura 2: grafo] {Count:N0}M nós analisados ({Edges:N0}M arestas)...",
                                    seenOrdinal / 1_000_000, edgeCount / 1_000_000);
                            }
                        }
                        it.Next();
                    }
                }

                scan2Sw.Stop();
                result.Phase2Minutes = scan2Sw.Elapsed.TotalMinutes;

                _logger.Information("   ✓ Varredura 2 concluída: {Nodes:N0} nós, {Edges:N0} arestas em {Secs:F1}s",
                    totalKeys, edgeCount, scan2Sw.Elapsed.TotalSeconds);

                // ═══════════════════════════════════════════════════════════════
                // BFS EM MEMÓRIA RAM
                // ═══════════════════════════════════════════════════════════════
                _logger.Information("🌊 Executando BFS a partir das raízes na RAM...");
                var bfsSw = Stopwatch.StartNew();

                var liveBits = new BitArray((int)totalKeys);
                var queue = new Queue<int>();

                foreach (var rootHash in stateRootHashes)
                {
                    var rootBytes = rootHash.ToByteArray();
                    if (index.TryLookup(rootBytes, out uint rootOrd))
                    {
                        if (!liveBits.Get((int)rootOrd))
                        {
                            liveBits.Set((int)rootOrd, true);
                            queue.Enqueue((int)rootOrd);
                        }
                    }
                    else
                    {
                        _logger.Warning("   ⚠️ Raiz de estado {Hash} não encontrada no banco!", rootHash);
                    }
                }

                if (queue.Count == 0)
                {
                    throw new InvalidOperationException("Nenhuma raiz de estado encontrada no banco: abortando antes da poda!");
                }

                long liveCount = 0;
                int level = 0;

                while (queue.Count > 0)
                {
                    int levelSize = queue.Count;
                    level++;

                    for (int i = 0; i < levelSize; i++)
                    {
                        int nodeOrd = queue.Dequeue();
                        liveCount++;

                        long startEdge = offsets[nodeOrd];
                        long endEdge = offsets[nodeOrd + 1];

                        for (long e = startEdge; e < endEdge; e++)
                        {
                            int childOrd = edges[e];
                            if (!liveBits.Get(childOrd))
                            {
                                liveBits.Set(childOrd, true);
                                queue.Enqueue(childOrd);
                            }
                        }
                    }
                }

                bfsSw.Stop();
                result.LiveNodes = liveCount;
                result.DeletedNodes = totalKeys - liveCount;

                _logger.Information("   ✓ BFS concluído em {Secs:F1}s: {Live:N0} nós vivos ({Pct:F1}%), {Dead:N0} mortos ({Levels} níveis)",
                    bfsSw.Elapsed.TotalSeconds, liveCount, (liveCount * 100.0) / totalKeys, result.DeletedNodes, level);

                // Libera a memória do grafo CSR antes da gravação no disco
                NativeMemory.Free(offsets);
                offsets = null;
                NativeMemory.Free(edges);
                edges = null;

                // ═══════════════════════════════════════════════════════════════
                // VARREDURA 3: Poda direta para o novo RocksDB com WriteBatch
                // ═══════════════════════════════════════════════════════════════
                _logger.Information("💾 [Varredura 3/3] Copiando nós vivos diretamente para {Dest}...", destStatesPath);
                var scan3Sw = Stopwatch.StartNew();

                Directory.CreateDirectory(destStatesPath);
                var writeOptions = new WriteOptions().SetSync(false);

                using (var destDb = OpenBulkWriteDb(destStatesPath))
                using (var srcDb = OpenReadOnlyDb(sourceStatesPath))
                using (var it = srcDb.NewIterator(readOptions: readOptions))
                {
                    using var batch = new WriteBatch();
                    int batchItems = 0;
                    long written = 0;
                    int currentOrd = 0;

                    it.SeekToFirst();
                    while (it.Valid())
                    {
                        var keySpan = it.Key();
                        if (keySpan.Length == 32)
                        {
                            if (liveBits.Get(currentOrd))
                            {
                                var valSpan = it.Value();
                                batch.Put(keySpan, valSpan);
                                batchItems++;
                                written++;

                                if (batchItems >= 8192)
                                {
                                    destDb.Write(batch, writeOptions);
                                    batch.Clear();
                                    batchItems = 0;

                                    if (written % 10_000_000 == 0)
                                    {
                                        _logger.Information("   [varredura 3: poda] {Count:N0}M nós gravados...", written / 1_000_000);
                                    }
                                }
                            }
                            currentOrd++;
                        }
                        it.Next();
                    }

                    if (batchItems > 0)
                    {
                        destDb.Write(batch, writeOptions);
                        batch.Clear();
                    }

                    // Flush final e sync
                    destDb.Flush(new FlushOptions().SetWaitForFlush(true));
                }

                scan3Sw.Stop();
                result.Phase3Minutes = scan3Sw.Elapsed.TotalMinutes;

                _logger.Information("   ✓ Varredura 3 concluída em {Secs:F1}s: {Count:N0} nós copiados com sucesso!",
                    scan3Sw.Elapsed.TotalSeconds, liveCount);

                overallStart.Stop();
                result.TotalMinutes = overallStart.Elapsed.TotalMinutes;
                result.Success = true;

                _logger.Information("✅ 3-Scan GC Pipeline concluído com sucesso total! 🦀");
                _logger.Information("   ⏱️ Tempo Total: {Total:F1} min (Scan1={S1:F1}m, Scan2={S2:F1}m, BFS={Bfs:F1}s, Scan3={S3:F1}m)",
                    result.TotalMinutes, result.Phase1Minutes, result.Phase2Minutes, bfsSw.Elapsed.TotalSeconds, result.Phase3Minutes);
                _logger.Information("   💾 Lixo removido: {Pct:F1}% ({Deleted:N0} nós deletados)",
                    (result.DeletedNodes * 100.0) / result.TotalNodes, result.DeletedNodes);
            }
            finally
            {
                if (offsets != null)
                {
                    NativeMemory.Free(offsets);
                }
                if (edges != null)
                {
                    NativeMemory.Free(edges);
                }
            }

            return result;
        }

        private static RocksDb OpenReadOnlyDb(string path)
        {
            var options = new DbOptions()
                .SetCreateIfMissing(false)
                .SetMaxOpenFiles(500);

            var blockOpts = new BlockBasedTableOptions()
                .SetFormatVersion(5);
            options.SetBlockBasedTableFactory(blockOpts);

            return RocksDb.OpenReadOnly(options, path, false);
        }

        private static RocksDb OpenBulkWriteDb(string path)
        {
            var options = new DbOptions()
                .SetCreateIfMissing(true)
                .SetMaxOpenFiles(500)
                .SetWriteBufferSize(64 * 1024 * 1024)
                .SetMaxWriteBufferNumber(6)
                .SetTargetFileSizeBase(64 * 1024 * 1024);

            var blockOpts = new BlockBasedTableOptions()
                .SetFormatVersion(5);
            options.SetBlockBasedTableFactory(blockOpts);

            return RocksDb.Open(options, path);
        }

        public void Dispose()
        {
        }
    }
}
