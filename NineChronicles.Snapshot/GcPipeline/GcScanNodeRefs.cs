using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Runtime.CompilerServices;

namespace NineChronicles.Snapshot.GcPipeline
{
    public enum NodeShape : byte
    {
        Full,
        Short,
        Value,
        Unknown,
    }

    /// <summary>
    /// Parser Bencodex estrutural zero-alocação para extração de referências do Merkle Patricia Trie (Libplanet).
    /// Espelha fielmente a implementação comprovada em Rust (node_refs.rs).
    /// </summary>
    public static class GcScanNodeRefs
    {
        public const int HashLength = 32;
        private const int MaxDepth = 128;
        private const int MaxItems = 17;

        /// <summary>
        /// Hash de uma subárvore/trie vazia no Libplanet: SHA256(b"n").
        /// Árvores vazias não possuem nós gravados no RocksDB e não devem ser expandidas.
        /// </summary>
        public static readonly byte[] EmptyRootHash = new byte[32]
        {
            0x1b, 0x16, 0xb1, 0xdf, 0x53, 0x8b, 0xa1, 0x2d,
            0xc3, 0xf9, 0x7e, 0xdb, 0xb8, 0x5c, 0xaa, 0x70,
            0x50, 0xd4, 0x6c, 0x14, 0x81, 0x34, 0x29, 0x0f,
            0xeb, 0xa8, 0x0f, 0x82, 0x36, 0xc8, 0x3d, 0xb9,
        };

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static bool IsEmptyRootHash(ReadOnlySpan<byte> hash)
        {
            return hash.SequenceEqual(EmptyRootHash);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool ParseLen(ReadOnlySpan<byte> d, int pos, out int len, out int after)
        {
            len = 0;
            after = 0;
            int p = pos;
            int n = 0;

            while (p < d.Length)
            {
                byte c = d[p];
                if (c < (byte)'0' || c > (byte)'9')
                {
                    break;
                }

                if (p - pos >= 10)
                {
                    return false;
                }

                n = (n * 10) + (c - (byte)'0');
                p++;
            }

            if (p == pos || p >= d.Length || d[p] != (byte)':')
            {
                return false;
            }

            len = n;
            after = p + 1;
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool SkipLenPrefixed(ReadOnlySpan<byte> d, int pos, out int end)
        {
            end = 0;
            if (!ParseLen(d, pos, out int len, out int after))
            {
                return false;
            }

            int e = after + len;
            if ((uint)e > (uint)d.Length)
            {
                return false;
            }

            end = e;
            return true;
        }

        private static bool SkipValue(ReadOnlySpan<byte> d, int pos, int depth, out int end)
        {
            end = 0;
            if (depth > MaxDepth || pos >= d.Length)
            {
                return false;
            }

            byte tag = d[pos];
            switch (tag)
            {
                case (byte)'n':
                case (byte)'t':
                case (byte)'f':
                    end = pos + 1;
                    return true;

                case (byte)'i':
                {
                    int p = pos + 1;
                    if (p < d.Length && d[p] == (byte)'-')
                    {
                        p++;
                    }

                    int start = p;
                    while (p < d.Length && d[p] >= (byte)'0' && d[p] <= (byte)'9')
                    {
                        p++;
                    }

                    if (p == start || p >= d.Length || d[p] != (byte)'e')
                    {
                        return false;
                    }

                    end = p + 1;
                    return true;
                }

                case (byte)'l':
                case (byte)'d':
                {
                    int p = pos + 1;
                    while (true)
                    {
                        if (p >= d.Length)
                        {
                            return false;
                        }

                        if (d[p] == (byte)'e')
                        {
                            end = p + 1;
                            return true;
                        }

                        if (!SkipValue(d, p, depth + 1, out int next))
                        {
                            return false;
                        }

                        p = next;
                    }
                }

                case (byte)'u':
                    return SkipLenPrefixed(d, pos + 1, out end);

                case (byte)'0':
                case (byte)'1':
                case (byte)'2':
                case (byte)'3':
                case (byte)'4':
                case (byte)'5':
                case (byte)'6':
                case (byte)'7':
                case (byte)'8':
                case (byte)'9':
                    return SkipLenPrefixed(d, pos, out end);

                default:
                    return false;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool TryGetHashAt(ReadOnlySpan<byte> d, int s, int e, out Hash32 hash)
        {
            hash = default;
            if (e - s == 3 + HashLength &&
                d[s] == (byte)'3' &&
                d[s + 1] == (byte)'2' &&
                d[s + 2] == (byte)':')
            {
                hash = new Hash32(d.Slice(s + 3, HashLength));
                return true;
            }
            return false;
        }

        /// <summary>
        /// Extrai referências estruturais Bencodex do registro bruto do trie.
        /// </summary>
        public static NodeShape ExtractTrieRefs(ReadOnlySpan<byte> d, List<Hash32> outHashes)
        {
            if (d.Length == 0 || d[0] != (byte)'l')
            {
                ExtractChildHashesByteScan(d, outHashes);
                return NodeShape.Unknown;
            }

            Span<int> itemStarts = stackalloc int[MaxItems];
            Span<int> itemEnds = stackalloc int[MaxItems];
            int n = 0;
            int pos = 1;

            while (pos < d.Length)
            {
                if (d[pos] == (byte)'e')
                {
                    break;
                }

                if (!SkipValue(d, pos, 1, out int nextEnd))
                {
                    ExtractChildHashesByteScan(d, outHashes);
                    return NodeShape.Unknown;
                }

                if (n == MaxItems)
                {
                    ExtractChildHashesByteScan(d, outHashes);
                    return NodeShape.Unknown;
                }

                itemStarts[n] = pos;
                itemEnds[n] = nextEnd;
                n++;
                pos = nextEnd;
            }

            if (pos + 1 != d.Length)
            {
                ExtractChildHashesByteScan(d, outHashes);
                return NodeShape.Unknown;
            }

            switch (n)
            {
                case 17: // FullNode
                {
                    for (int i = 0; i < 17; i++)
                    {
                        if (TryGetHashAt(d, itemStarts[i], itemEnds[i], out var h))
                        {
                            outHashes.Add(h);
                        }
                    }
                    return NodeShape.Full;
                }

                case 2: // ShortNode ou ValueNode
                {
                    int firstStart = itemStarts[0];
                    byte firstByte = d[firstStart];

                    if (firstByte == (byte)'n')
                    {
                        // ValueNode: [Null, Value]
                        if (TryGetHashAt(d, itemStarts[1], itemEnds[1], out var h))
                        {
                            outHashes.Add(h);
                        }
                        return NodeShape.Value;
                    }
                    else if (firstByte >= (byte)'0' && firstByte <= (byte)'9')
                    {
                        // ShortNode: [Binary(path), Child]
                        if (TryGetHashAt(d, itemStarts[1], itemEnds[1], out var h))
                        {
                            outHashes.Add(h);
                        }
                        return NodeShape.Short;
                    }
                    else
                    {
                        ExtractChildHashesByteScan(d, outHashes);
                        return NodeShape.Unknown;
                    }
                }

                case 1:
                    return NodeShape.Value;

                default:
                    ExtractChildHashesByteScan(d, outHashes);
                    return NodeShape.Unknown;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void ExtractChildHashesByteScan(ReadOnlySpan<byte> val, List<Hash32> outHashes)
        {
            int i = 0;
            int limit = val.Length - 35;

            while (i <= limit)
            {
                if (val[i] == (byte)'3' && val[i + 1] == (byte)'2' && val[i + 2] == (byte)':')
                {
                    outHashes.Add(new Hash32(val.Slice(i + 3, 32)));
                    i += 35;
                }
                else
                {
                    i++;
                }
            }
        }
    }
}
