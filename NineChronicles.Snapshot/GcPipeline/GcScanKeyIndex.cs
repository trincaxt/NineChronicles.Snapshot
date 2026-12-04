using System;
using System.IO;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace NineChronicles.Snapshot.GcPipeline
{
    /// <summary>
    /// KeyIndex compacto de 12 bytes por chave alocado em memória nativa (unmanaged).
    /// Zero pressão sobre o Garbage Collector do .NET.
    /// 
    /// Cada entrada guarda apenas os bytes 3..14 da chave (12 bytes).
    /// Os 3 primeiros bytes formam o bucket da tabela de prefixos (16.777.216 baldes ou 256^3).
    /// </summary>
    public sealed unsafe class GcScanKeyIndex : IDisposable
    {
        public const int KeySuffixLen = 12;      // bytes 3..14
        public const int KeyPrefixLen = 15;      // 3 do bucket + 12 do sufixo
        public const int PrefixBuckets = 1 << 24; // 16.777.216 buckets (3 bytes de prefixo: 0x000000..0xFFFFFF)
        public const int ChunkSize = 1 << 22;    // ~4.19M entradas por chunk (~50 MB por chunk)

        private byte*[] _chunks;
        private int _totalEntries;
        private uint* _starts; // Tabela de prefixos: starts[p] = ordinal da primeira chave com prefixo >= p
        private readonly byte[] _prevKey = new byte[32];
        private bool _hasPrev;
        private bool _disposed;

        public int Count => _totalEntries;

        public GcScanKeyIndex(int initialCapacity = 0)
        {
            _chunks = new byte*[4];
            // Aloca tabela de prefixos na memória não gerenciada: (2^24 + 1) * 4 bytes = ~67 MB
            _starts = (uint*)NativeMemory.AllocZeroed((nuint)(PrefixBuckets + 1), sizeof(uint));
        }

        /// <summary>
        /// Adiciona uma chave ordenada de 32 bytes durante a Varredura 1.
        /// As chaves do RocksDB chegam estritamente em ordem lexicográfica.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Push(ReadOnlySpan<byte> key)
        {
            if (key.Length != 32)
            {
                throw new ArgumentException("A chave deve ter 32 bytes.", nameof(key));
            }

            if (_totalEntries == int.MaxValue)
            {
                throw new InvalidDataException(
                    "Mais de 2 bilhões de chaves: o índice usa ordinais de 32 bits.");
            }

            if (_hasPrev)
            {
                int cmp = key.SequenceCompareTo(_prevKey);
                if (cmp <= 0)
                {
                    throw new InvalidDataException(
                        $"Chaves fora de ordem ou duplicadas na varredura (ordinal {_totalEntries}).");
                }

                if (key.Slice(0, KeyPrefixLen).SequenceEqual(_prevKey.AsSpan(0, KeyPrefixLen)))
                {
                    throw new InvalidDataException(
                        $"Colisão: duas chaves reais compartilham os mesmos {KeyPrefixLen} primeiros bytes " +
                        $"(ordinal {_totalEntries}). O índice compacto não serve para este DB; " +
                        "use o pipeline com export.");
                }
            }

            key.CopyTo(_prevKey);
            _hasPrev = true;

            int ord = _totalEntries;
            int chunkIdx = ord / ChunkSize;
            int offsetInChunk = (ord % ChunkSize) * KeySuffixLen;

            if (chunkIdx >= _chunks.Length)
            {
                var grown = new byte*[Math.Max(_chunks.Length * 2, chunkIdx + 1)];
                Array.Copy(_chunks, grown, _chunks.Length);
                _chunks = grown;
            }

            if (_chunks[chunkIdx] == null)
            {
                // Aloca chunk nativo de 50 MB
                _chunks[chunkIdx] = (byte*)NativeMemory.Alloc((nuint)(ChunkSize * KeySuffixLen));
            }

            // Copia bytes 3..14 (12 bytes)
            fixed (byte* kPtr = key)
            {
                Unsafe.CopyBlockUnaligned(_chunks[chunkIdx] + offsetInChunk, kPtr + 3, KeySuffixLen);
            }

            // Atualiza prefix bucket
            int p = ((key[0] << 16) | (key[1] << 8) | key[2]) + 1;
            if (p < PrefixBuckets + 1)
            {
                // Se starts[p] ainda for 0 e p > 0, o bucket p começa em ord + 1
                // Como as chaves são ordenadas, preenchemos o avanço
                _starts[p] = (uint)(ord + 1);
            }

            _totalEntries++;
        }

        /// <summary>
        /// Finaliza a construção da tabela de prefixos (preenchendo gaps cumulativos).
        /// </summary>
        public void Finish()
        {
            uint current = 0;
            for (int i = 0; i <= PrefixBuckets; i++)
            {
                if (_starts[i] < current)
                {
                    _starts[i] = current;
                }
                else
                {
                    current = _starts[i];
                }
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private ReadOnlySpan<byte> GetSuffix(int ord)
        {
            int chunkIdx = ord / ChunkSize;
            int offsetInChunk = (ord % ChunkSize) * KeySuffixLen;
            return new ReadOnlySpan<byte>(_chunks[chunkIdx] + offsetInChunk, KeySuffixLen);
        }

        /// <summary>
        /// Balde (prefixo de 3 bytes) ao qual o ordinal pertence.
        /// </summary>
        public int BucketOf(int ordinal)
        {
            uint target = (uint)ordinal;
            int lo = 0;
            int hi = PrefixBuckets + 1;
            while (lo < hi)
            {
                int mid = (lo + hi) >> 1;
                if (_starts[mid] <= target)
                {
                    lo = mid + 1;
                }
                else
                {
                    hi = mid;
                }
            }

            return lo - 1;
        }

        /// <summary>
        /// Avança o balde até o que contém <paramref name="ordinal"/> (os ordinais só
        /// crescem durante uma varredura).
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int AdvanceBucket(int bucket, int ordinal)
        {
            uint target = (uint)ordinal;
            while (bucket + 1 < PrefixBuckets && _starts[bucket + 1] <= target)
            {
                bucket++;
            }

            return bucket;
        }

        /// <summary>
        /// A chave varrida na posição <paramref name="ordinal"/> (balde <paramref name="bucket"/>)
        /// é a mesma que o índice guardou? Confere os 15 primeiros bytes: basta para detectar
        /// o DB mudando ou os ordinais desalinhando entre as varreduras.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool Matches(int bucket, int ordinal, ReadOnlySpan<byte> key)
        {
            return key.Length >= KeyPrefixLen
                && key[0] == (byte)(bucket >> 16)
                && key[1] == (byte)(bucket >> 8)
                && key[2] == (byte)bucket
                && GetSuffix(ordinal).SequenceEqual(key.Slice(3, KeySuffixLen));
        }

        /// <summary>
        /// Procura uma chave de 32 bytes no índice. Retorna o ordinal u32 se encontrar.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryLookup(ReadOnlySpan<byte> key, out uint ordinal)
        {
            ordinal = 0;
            if (key.Length != 32)
            {
                return false;
            }

            int p = (key[0] << 16) | (key[1] << 8) | key[2];
            int lo = (int)_starts[p];
            int hi = (int)_starts[p + 1];

            ReadOnlySpan<byte> want = key.Slice(3, KeySuffixLen);

            while (lo < hi)
            {
                int mid = (lo + hi) >>> 1;
                ReadOnlySpan<byte> cand = GetSuffix(mid);
                int cmp = cand.SequenceCompareTo(want);

                if (cmp < 0)
                {
                    lo = mid + 1;
                }
                else if (cmp > 0)
                {
                    hi = mid;
                }
                else
                {
                    ordinal = (uint)mid;
                    return true;
                }
            }

            return false;
        }

        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;

            if (_starts != null)
            {
                NativeMemory.Free(_starts);
                _starts = null;
            }

            if (_chunks != null)
            {
                for (int i = 0; i < _chunks.Length; i++)
                {
                    if (_chunks[i] != null)
                    {
                        NativeMemory.Free(_chunks[i]);
                        _chunks[i] = null;
                    }
                }
                _chunks = null;
            }
        }
    }
}
