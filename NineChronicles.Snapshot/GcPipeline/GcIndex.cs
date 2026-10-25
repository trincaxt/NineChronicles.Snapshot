using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.IO.MemoryMappedFiles;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Libplanet.Common;
using Microsoft.Win32.SafeHandles;
using Serilog;

namespace NineChronicles.Snapshot.GcPipeline
{
    // ─────────────────────────────────────────────────────────────────────────
    // Índice ordenado hash→offset do export + BFS por nível + bitset de vivos.
    //
    // Port fiel do gc_index.rs (Rust). Por que funciona sem dicionário: o export
    // é gerado iterando o RocksDB em ordem de chave, então as chaves saem em
    // ordem crescente. Logo:
    //   ordinal (posição no export) == posição no índice == ordem por hash == ordem por offset.
    // Isso dá três coisas de graça:
    //   1. lookup hash→ordinal por tabela de buckets + busca binária curta (sem hashmap);
    //   2. conjunto de vivos = bitset indexado pelo ordinal (N bits, ~12 MB p/ 100M nós);
    //   3. ordenar a fronteira do BFS por ordinal = ordenar por offset (leitura monotônica).
    //
    // Formato do índice: N entradas de 40 bytes = [key:32][offset:8 LE], sem header.
    // `offset` é a posição do início do registro (key32+len4+value) em states_export.bin.
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>Caminho do índice derivado do export: states_export.bin → states_export.idx</summary>
    public static class GcIndexPaths
    {
        public static string IndexPathFor(string exportFile) => Path.ChangeExtension(exportFile, "idx");
    }

    /// <summary>
    /// Export binário mapeado em memória. Formato: [key:32b][val_len:4b LE][val:Nb] repetido.
    /// Zero cópia: os spans devolvidos apontam direto pro mmap.
    /// </summary>
    public sealed unsafe class ExportFile : IDisposable
    {
        public const int KeyLength = 32;
        public const int HeaderLength = KeyLength + 4;
        public const int MaxValueLength = 100_000_000;

        private readonly MemoryMappedFile _mmf;
        private readonly MemoryMappedViewAccessor _view;
        private readonly byte* _base;
        private bool _pointerAcquired;
        private bool _disposed;

        public long Length { get; }

        public ExportFile(string path, bool randomAccess)
        {
            var info = new FileInfo(path);
            if (!info.Exists)
            {
                throw new FileNotFoundException($"Export não encontrado: {path}", path);
            }

            if (info.Length == 0)
            {
                throw new InvalidDataException($"Export vazio: {path}");
            }

            Length = info.Length;

            // RandomAccess => posix_fadvise(RANDOM): desliga o readahead do kernel,
            // senão cada leitura aleatória do BFS puxa ~128 KB à toa.
            var fs = new FileStream(
                path,
                FileMode.Open,
                FileAccess.Read,
                FileShare.Read,
                1,
                randomAccess ? FileOptions.RandomAccess : FileOptions.SequentialScan);
            try
            {
                _mmf = MemoryMappedFile.CreateFromFile(
                    fs, null, 0, MemoryMappedFileAccess.Read, HandleInheritability.None, leaveOpen: false);
            }
            finally
            {
                fs.Dispose();
            }

            _view = _mmf.CreateViewAccessor(0, Length, MemoryMappedFileAccess.Read);
            byte* p = null;
            _view.SafeMemoryMappedViewHandle.AcquirePointer(ref p);
            _pointerAcquired = true;
            _base = p + _view.PointerOffset;
        }

        /// <summary>
        /// Lê o registro em <paramref name="offset"/>. Devolve false se o registro não
        /// couber inteiro no arquivo (export truncado).
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryReadRecord(
            long offset,
            out ReadOnlySpan<byte> key,
            out ReadOnlySpan<byte> value,
            out long next)
        {
            key = default;
            value = default;
            next = 0;

            if (offset < 0 || offset + HeaderLength > Length)
            {
                return false;
            }

            byte* p = _base + offset;
            int valLen = Unsafe.ReadUnaligned<int>(p + KeyLength);
            long valueOffset = offset + HeaderLength;

            if (valLen < 0 || valLen > MaxValueLength || valueOffset + valLen > Length)
            {
                return false;
            }

            key = new ReadOnlySpan<byte>(p, KeyLength);
            value = new ReadOnlySpan<byte>(_base + valueOffset, valLen);
            next = valueOffset + valLen;
            return true;
        }

        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;

            if (_pointerAcquired)
            {
                _view.SafeMemoryMappedViewHandle.ReleasePointer();
                _pointerAcquired = false;
            }

            _view.Dispose();
            _mmf.Dispose();
        }
    }

    // ───────────────────────────── escrita do índice ─────────────────────────────

    /// <summary>
    /// Escreve o índice durante o export. Exige chaves estritamente crescentes
    /// (se o RocksDB não entregar em ordem, falha alto em vez de gerar índice inválido).
    /// Escreve em &lt;path&gt;.partial e só renomeia no Finish(): índice incompleto nunca é usado.
    /// </summary>
    public sealed class IndexWriter : IDisposable
    {
        public const int EntryLength = 40; // 32 (key) + 8 (offset LE)

        private readonly FileStream _stream;
        private readonly string _partialPath;
        private readonly string _finalPath;
        private readonly byte[] _last = new byte[ExportFile.KeyLength];
        private bool _hasLast;
        private bool _finished;
        private long _count;

        public IndexWriter(string path)
        {
            _finalPath = path;
            _partialPath = path + ".partial";
            _stream = new FileStream(
                _partialPath,
                FileMode.Create,
                FileAccess.Write,
                FileShare.None,
                16 * 1024 * 1024,
                FileOptions.SequentialScan);
        }

        public long Count => _count;

        public void Push(ReadOnlySpan<byte> key, long offset)
        {
            if (key.Length != ExportFile.KeyLength)
            {
                throw new ArgumentException(
                    $"chave com {key.Length} bytes (esperado {ExportFile.KeyLength})", nameof(key));
            }

            if (_hasLast && key.SequenceCompareTo(_last) <= 0)
            {
                throw new InvalidDataException(
                    $"export fora de ordem na entrada {_count}: o índice exige chaves estritamente crescentes " +
                    "(duplicata também é erro)");
            }

            var entry = new byte[EntryLength];
            key.CopyTo(entry);
            BinaryPrimitives.WriteInt64LittleEndian(entry.AsSpan(ExportFile.KeyLength), offset);
            _stream.Write(entry, 0, EntryLength);

            key.CopyTo(_last);
            _hasLast = true;
            _count++;
        }

        /// <summary>Fecha o arquivo e publica o índice (rename atômico).</summary>
        public long Finish()
        {
            if (_finished)
            {
                return _count;
            }

            _stream.Flush();
            _stream.Dispose();
            File.Move(_partialPath, _finalPath, overwrite: true);
            _finished = true;
            return _count;
        }

        public void Dispose()
        {
            if (_finished)
            {
                return;
            }

            _stream.Dispose();
            try
            {
                File.Delete(_partialPath);
            }
            catch (IOException)
            {
                // sobrou um .partial que ninguém vai usar; o nome já impede uso acidental
            }
        }
    }

    /// <summary>Gera o índice a partir de um export já existente (varredura sequencial).</summary>
    public static unsafe class IndexBuilder
    {
        public static long BuildFromExport(string exportFilePath, string indexFilePath)
        {
            using var export = new ExportFile(exportFilePath, randomAccess: false);
            using var writer = new IndexWriter(indexFilePath);

            long offset = 0;
            while (offset < export.Length)
            {
                if (!export.TryReadRecord(offset, out var key, out _, out var next))
                {
                    throw new InvalidDataException(
                        $"Export truncado ou corrompido: registro incompleto no offset {offset} de {export.Length} bytes");
                }

                writer.Push(key, offset);
                offset = next;
            }

            return writer.Finish();
        }
    }

    // ───────────────────────────── leitura do índice ─────────────────────────────

    /// <summary>
    /// Índice hash→ordinal com tabela de buckets (2^bits) + busca binária curta dentro do bucket.
    /// mmap do arquivo: 201M nós = 8 GB de índice sem ocupar RAM.
    /// </summary>
    public sealed unsafe class GcIndex : IDisposable
    {
        public const int EntryLength = IndexWriter.EntryLength;
        private const int MaxBucketBits = 24; // 2^24 * 4 B = 64 MB de tabela no máximo

        private readonly MemoryMappedFile _mmf;
        private readonly MemoryMappedViewAccessor _view;
        private readonly byte* _base;
        private readonly uint[] _starts;
        private readonly int _bits;
        private readonly int _count;
        private bool _pointerAcquired;
        private bool _disposed;

        private GcIndex(
            MemoryMappedFile mmf,
            MemoryMappedViewAccessor view,
            byte* basePtr,
            int count,
            int bits,
            uint[] starts)
        {
            _mmf = mmf;
            _view = view;
            _base = basePtr;
            _count = count;
            _bits = bits;
            _starts = starts;
        }

        public int Count => _count;

        public static GcIndex Open(string indexPath, ExportFile export)
        {
            var info = new FileInfo(indexPath);
            if (!info.Exists)
            {
                throw new FileNotFoundException($"Índice não encontrado: {indexPath}", indexPath);
            }

            long byteLength = info.Length;
            if (byteLength == 0 || byteLength % EntryLength != 0)
            {
                throw new InvalidDataException(
                    $"Índice inválido: {byteLength} bytes não é múltiplo de {EntryLength}");
            }

            long n64 = byteLength / EntryLength;
            if (n64 > int.MaxValue)
            {
                throw new InvalidDataException($"Índice com {n64:N0} entradas excede int");
            }

            int n = (int)n64;

            // ~4 entradas por bucket em média, entre 2^1 e 2^24 buckets
            int bits = (int)Math.Clamp(
                Math.Ceiling(Math.Log2(Math.Max(2, n / 4))), 1, MaxBucketBits);
            var starts = new uint[(1 << bits) + 1];

            var fs = new FileStream(
                indexPath,
                FileMode.Open,
                FileAccess.Read,
                FileShare.Read,
                1,
                FileOptions.RandomAccess);
            MemoryMappedFile mmf;
            MemoryMappedViewAccessor view;
            byte* basePtr;
            try
            {
                mmf = MemoryMappedFile.CreateFromFile(
                    fs, null, 0, MemoryMappedFileAccess.Read, HandleInheritability.None, leaveOpen: false);
            }
            finally
            {
                fs.Dispose();
            }

            view = mmf.CreateViewAccessor(0, byteLength, MemoryMappedFileAccess.Read);
            byte* p = null;
            view.SafeMemoryMappedViewHandle.AcquirePointer(ref p);
            basePtr = p + view.PointerOffset;

            var index = new GcIndex(mmf, view, basePtr, n, bits, starts);
            index._pointerAcquired = true;

            try
            {
                index.ValidateAndBuildBuckets(export);
            }
            catch
            {
                index.Dispose();
                throw;
            }

            return index;
        }

        /// <summary>
        /// Valida o índice contra o export: chaves e offsets estritamente crescentes,
        /// primeiro offset 0, e o último registro termina exatamente no fim do export
        /// (pega export truncado ou índice de outra geração).
        /// </summary>
        private void ValidateAndBuildBuckets(ExportFile export)
        {
            var prevKey = new byte[ExportFile.KeyLength];
            bool hasPrev = false;
            long prevOffset = 0;

            for (int i = 0; i < _count; i++)
            {
                byte* e = _base + (long)i * EntryLength;
                var key = new ReadOnlySpan<byte>(e, ExportFile.KeyLength);
                long offset = Unsafe.ReadUnaligned<long>(e + ExportFile.KeyLength);

                if (hasPrev)
                {
                    if (key.SequenceCompareTo(prevKey) <= 0 || offset <= prevOffset)
                    {
                        throw new InvalidDataException($"Índice fora de ordem na entrada {i}");
                    }
                }
                else if (offset != 0)
                {
                    throw new InvalidDataException(
                        $"Primeiro registro do índice deveria estar no offset 0 (achei {offset})");
                }

                key.CopyTo(prevKey);
                hasPrev = true;
                prevOffset = offset;

                _starts[PrefixOf(key) + 1]++;
            }

            for (int p = 0; p < (1 << _bits); p++)
            {
                _starts[p + 1] += _starts[p];
            }

            // O último registro tem que fechar exatamente o export.
            int last = _count - 1;
            long lastOffset = Offset(last);
            if (!export.TryReadRecord(lastOffset, out var lastKey, out _, out var lastNext) ||
                lastNext != export.Length ||
                !lastKey.SequenceEqual(Key(last)))
            {
                throw new InvalidDataException(
                    $"Índice não corresponde ao export (último registro não fecha em {export.Length} bytes). " +
                    "Export truncado ou índice de outra execução.");
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int PrefixOf(ReadOnlySpan<byte> key)
        {
            uint first4 = BinaryPrimitives.ReadUInt32BigEndian(key);
            return (int)(first4 >> (32 - _bits));
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public ReadOnlySpan<byte> Key(int ordinal) =>
            new ReadOnlySpan<byte>(_base + (long)ordinal * EntryLength, ExportFile.KeyLength);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public long Offset(int ordinal)
        {
            byte* e = _base + (long)ordinal * EntryLength + ExportFile.KeyLength;
            return Unsafe.ReadUnaligned<long>(e);
        }

        /// <summary>
        /// hash → ordinal. -1 se o hash não existe no export
        /// (dangling ref: ignorar, igual ao BFS fixpoint antigo).
        /// </summary>
        public int Lookup(in Hash32 key)
        {
            Span<byte> buf = stackalloc byte[ExportFile.KeyLength];
            key.CopyTo(buf);

            ulong k0 = BinaryPrimitives.ReadUInt64BigEndian(buf);
            ulong k1 = BinaryPrimitives.ReadUInt64BigEndian(buf.Slice(8));
            ulong k2 = BinaryPrimitives.ReadUInt64BigEndian(buf.Slice(16));
            ulong k3 = BinaryPrimitives.ReadUInt64BigEndian(buf.Slice(24));

            int p = (int)((k0 >> 32) >> (32 - _bits));
            int lo = (int)_starts[p];
            int hi = (int)_starts[p + 1];

            while (lo < hi)
            {
                int mid = (lo + hi) >> 1;
                byte* e = _base + (long)mid * EntryLength;

                // chaves comparadas como 4 ulongs big-endian = ordem lexicográfica de bytes
                ulong a0 = BinaryPrimitives.ReverseEndianness(Unsafe.ReadUnaligned<ulong>(e));
                if (a0 != k0)
                {
                    if (a0 < k0)
                    {
                        lo = mid + 1;
                    }
                    else
                    {
                        hi = mid;
                    }

                    continue;
                }

                ulong a1 = BinaryPrimitives.ReverseEndianness(Unsafe.ReadUnaligned<ulong>(e + 8));
                if (a1 != k1)
                {
                    if (a1 < k1)
                    {
                        lo = mid + 1;
                    }
                    else
                    {
                        hi = mid;
                    }

                    continue;
                }

                ulong a2 = BinaryPrimitives.ReverseEndianness(Unsafe.ReadUnaligned<ulong>(e + 16));
                if (a2 != k2)
                {
                    if (a2 < k2)
                    {
                        lo = mid + 1;
                    }
                    else
                    {
                        hi = mid;
                    }

                    continue;
                }

                ulong a3 = BinaryPrimitives.ReverseEndianness(Unsafe.ReadUnaligned<ulong>(e + 24));
                if (a3 != k3)
                {
                    if (a3 < k3)
                    {
                        lo = mid + 1;
                    }
                    else
                    {
                        hi = mid;
                    }

                    continue;
                }

                return mid;
            }

            return -1;
        }

        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;

            if (_pointerAcquired)
            {
                _view.SafeMemoryMappedViewHandle.ReleasePointer();
                _pointerAcquired = false;
            }

            _view.Dispose();
            _mmf.Dispose();
        }
    }

    // ───────────────────────────── bitset de vivos ─────────────────────────────

    /// <summary>
    /// Conjunto de nós vivos: bit i = i-ésimo registro do export.
    /// 100M nós = 12,5 MB (contra ~18 GB de HashSet&lt;string&gt; com hex).
    /// </summary>
    public sealed class LiveSet
    {
        private readonly long[] _words;

        public LiveSet(long count)
        {
            if (count < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(count));
            }

            Count = count;
            _words = new long[(count + 63) >> 6];
        }

        private LiveSet(long count, long[] words)
        {
            Count = count;
            _words = words;
        }

        /// <summary>Número de bits (registros do export).</summary>
        public long Count { get; }

        /// <summary>Buffer atômico usado pelo BFS (Interlocked). Não copiar.</summary>
        public long[] Words => _words;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool Get(long ordinal) =>
            ordinal >= 0 && ordinal < Count && ((_words[ordinal >> 6] >> (int)(ordinal & 63)) & 1L) == 1L;

        public long CountOnes()
        {
            long total = 0;
            foreach (long w in _words)
            {
                total += BitOperations.PopCount((ulong)w);
            }

            return total;
        }

        /// <summary>Formato: [n:8 LE][words: 8 LE cada]</summary>
        public void Save(string path)
        {
            using var fs = new FileStream(
                path, FileMode.Create, FileAccess.Write, FileShare.None, 1 << 20, FileOptions.SequentialScan);
            var header = new byte[8];
            BinaryPrimitives.WriteInt64LittleEndian(header, Count);
            fs.Write(header, 0, 8);

            var buf = new byte[8192];
            int used = 0;
            foreach (long w in _words)
            {
                if (used + 8 > buf.Length)
                {
                    fs.Write(buf, 0, used);
                    used = 0;
                }

                BinaryPrimitives.WriteInt64LittleEndian(buf.AsSpan(used), w);
                used += 8;
            }

            if (used > 0)
            {
                fs.Write(buf, 0, used);
            }

            fs.Flush();
        }

        public static LiveSet Load(string path)
        {
            byte[] bytes = File.ReadAllBytes(path);
            if (bytes.Length < 8)
            {
                throw new InvalidDataException($"Bitset truncado: {path}");
            }

            long n = BinaryPrimitives.ReadInt64LittleEndian(bytes);
            long nWords = (n + 63) / 64;
            if (n < 0 || bytes.Length != 8 + nWords * 8)
            {
                throw new InvalidDataException(
                    $"Bitset com tamanho inconsistente (n={n}, bytes={bytes.Length}): {path}");
            }

            var words = new long[nWords];
            for (long i = 0; i < nWords; i++)
            {
                words[i] = BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan((int)(8 + i * 8)));
            }

            return new LiveSet(n, words);
        }
    }

    // ───────────────────── cursor de leitura aleatória (pread) ─────────────────────

    /// <summary>
    /// Leitor de registros por pread com janela pequena, para acesso aleatório no export.
    ///
    /// Por que não mmap aqui: mapear 66 GB faz o kernel contar todas as páginas mapeadas
    /// no RSS do processo. Num host com 29 GB de RAM o BFS chegava a ~24 GB de RSS, entrava
    /// em reclaim/swap e caía de 260 mil para 15 mil nós por segundo (e travava a máquina).
    /// Com pread o processo fica em poucos MB; o cache continua no buff/cache do kernel,
    /// que sabe descartar página limpa sem mexer no RSS de ninguém.
    ///
    /// Custo: nenhum em bytes (medido: 455 s e o mesmo bitset bit a bit nos dois modos, no
    /// states real de 84,6M nós). A janela avança na ordem dos offsets e só reaproveita
    /// quando o próximo registro cai dentro dela; janelas maiores pioram, porque nos níveis
    /// esparsos a distância média entre dois registros vivos já é maior que a janela.
    /// </summary>
    public sealed class ExportCursor : IDisposable
    {
        // 8 KB é o ponto medido: a janela avança com a fronteira ordenada por offset e
        // reaproveita quando o próximo registro cai dentro dela. Janelas maiores (64 KB)
        // pioram: nos níveis esparsos (1-3% dos registros) cada registro vira uma leitura
        // de 64 KB, e o total pedido ao kernel dobra (183 GB contra 55 GB por volta).
        private const int WindowSize = 8 * 1024;

        private readonly SafeFileHandle _handle;
        private readonly long _length;
        private readonly byte[] _window = ArrayPool<byte>.Shared.Rent(WindowSize);
        private readonly byte[] _scratch = new byte[ExportFile.KeyLength];

        private byte[] _large = Array.Empty<byte>();
        private long _windowStart = -1;
        private int _windowLength;
        private bool _disposed;

        public ExportCursor(SafeFileHandle handle, long length)
        {
            _handle = handle;
            _length = length;
        }

        /// <summary>
        /// Lê o registro em <paramref name="offset"/>. Devolve false se o registro não
        /// couber inteiro no arquivo (export truncado). As spans devolvidas valem até a
        /// próxima chamada neste mesmo cursor.
        /// </summary>
        public bool TryRead(long offset, out ReadOnlySpan<byte> key, out ReadOnlySpan<byte> value)
        {
            key = default;
            value = default;

            if (offset < 0 || offset + ExportFile.HeaderLength > _length)
            {
                return false;
            }

            ReadOnlySpan<byte> head = EnsureWindow(offset, ExportFile.HeaderLength);
            if (!LeaveHead(offset, head, out key, out value))
            {
                return false;
            }

            return true;
        }

        private bool LeaveHead(long offset, ReadOnlySpan<byte> head, out ReadOnlySpan<byte> key, out ReadOnlySpan<byte> value)
        {
            key = default;
            value = default;

            int valLen = BinaryPrimitives.ReadInt32LittleEndian(head.Slice(ExportFile.KeyLength));
            long valueOffset = offset + ExportFile.HeaderLength;

            if (valLen < 0 || valLen > ExportFile.MaxValueLength || valueOffset + valLen > _length)
            {
                return false;
            }

            if (valueOffset + valLen <= _windowStart + _windowLength)
            {
                // Caso comum (>99%): key e value no mesmo bloco já lido.
                key = head.Slice(0, ExportFile.KeyLength);
                value = new ReadOnlySpan<byte>(_window, (int)(valueOffset - _windowStart), valLen);
                return true;
            }

            // O valor não cabe na janela atual: a chave aponta para a janela, que vai ser
            // trocada agora, então copia antes.
            head.Slice(0, ExportFile.KeyLength).CopyTo(_scratch);
            key = _scratch;

            if (valLen <= WindowSize)
            {
                value = EnsureWindow(valueOffset, valLen).Slice(0, valLen);
                return true;
            }

            // Valor maior que a janela: lê direto num buffer dedicado (raro, mas existe:
            // contas com muito estado passam de centenas de KB).
            if (_large.Length < valLen)
            {
                _large = new byte[valLen];
            }

            value = _large.AsSpan(0, valLen);
            return ReadAt(_large, valLen, valueOffset) == valLen;
        }

        /// <summary>Garante que a janela cobre [offset, offset+count).</summary>
        private ReadOnlySpan<byte> EnsureWindow(long offset, int count)
        {
            if (offset >= _windowStart && offset + count <= _windowStart + _windowLength)
            {
                return new ReadOnlySpan<byte>(_window, (int)(offset - _windowStart), count);
            }

            int want = (int)Math.Min(WindowSize, _length - offset);
            int read = ReadAt(_window, want, offset);
            _windowStart = offset;
            _windowLength = read;

            if (read < count)
            {
                throw new InvalidDataException(
                    $"Export truncado: pedi {count} bytes no offset {offset}, vieram {read}");
            }

            return new ReadOnlySpan<byte>(_window, 0, count);
        }

        private int ReadAt(byte[] buffer, int count, long offset)
        {
            int done = 0;
            while (done < count)
            {
                int n = RandomAccess.Read(_handle, buffer.AsSpan(done, count - done), offset + done);
                if (n <= 0)
                {
                    break;
                }

                done += n;
            }

            return done;
        }

        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            ArrayPool<byte>.Shared.Return(_window);
        }
    }

    // ───────────────────────────── BFS por nível ─────────────────────────────

    /// <summary>
    /// BFS por nível sobre o índice. Cada nível: ordena a fronteira por ordinal (= por offset),
    /// lê só esses registros do export em paralelo e marca os filhos no bitset atômico.
    /// Filho que não existe no índice é ignorado (dangling ref), igual ao BFS fixpoint.
    /// </summary>
    public static class GcIndexedFilter
    {
        private const int ChunkSize = 4096;

        public static BfsResult RunBfsIndexed(
            string exportFilePath,
            string indexFilePath,
            IEnumerable<HashDigest<SHA256>> roots,
            string liveBitsFilePath,
            ILogger logger)
        {
            logger.Information("🌳 BFS indexado por nível (índice hash→offset + bitset)...");

            var openStart = Stopwatch.StartNew();

            // Export aberto via mmap só para validar o índice (poucas páginas tocadas).
            using var export = new ExportFile(exportFilePath, randomAccess: false);
            using var index = GcIndex.Open(indexFilePath, export);

            // Leitura dos registros do BFS por pread (ver ExportCursor).
            // RandomAccess aqui é de propósito: cada thread varre uma fatia própria do
            // arquivo em ordem, e o readahead do kernel (que é por descritor, não por
            // thread) não consegue seguir 16 fluxos — só faz pré-buscar 128 KB à toa
            // em cada leitura.
            using var exportStream = new FileStream(
                exportFilePath,
                FileMode.Open,
                FileAccess.Read,
                FileShare.Read,
                1,
                FileOptions.RandomAccess);
            SafeFileHandle exportHandle = exportStream.SafeFileHandle;

            logger.Information(
                "   Índice: {N:N0} entradas validadas em {S:F1}s ({GB:F2} GB)",
                index.Count,
                openStart.Elapsed.TotalSeconds,
                new FileInfo(indexFilePath).Length / 1_000_000_000.0);

            var live = new LiveSet(index.Count);
            long[] words = live.Words;

            bool Claim(int ordinal)
            {
                long mask = 1L << (ordinal & 63);
                return (Interlocked.Or(ref words[ordinal >> 6], mask) & mask) == 0;
            }

            var frontier = new List<int>();
            foreach (HashDigest<SHA256> root in roots)
            {
                var hash = new Hash32(root.ToByteArray());
                int ordinal = index.Lookup(in hash);
                if (ordinal >= 0 && Claim(ordinal))
                {
                    frontier.Add(ordinal);
                }
            }

            long liveCount = frontier.Count;
            int level = 0;

            while (frontier.Count > 0)
            {
                var levelStart = Stopwatch.StartNew();
                frontier.Sort();
                int size = frontier.Count;
                int chunks = (size + ChunkSize - 1) / ChunkSize;
                var parts = new List<int>[chunks];

                try
                {
                    Parallel.For(0, chunks, ci =>
                    {
                        int from = ci * ChunkSize;
                        int to = Math.Min(from + ChunkSize, size);
                        var discovered = new List<int>();
                        var children = new List<Hash32>(32);
                        using var cursor = new ExportCursor(exportHandle, export.Length);

                        for (int k = from; k < to; k++)
                        {
                            int ordinal = frontier[k];
                            long offset = index.Offset(ordinal);

                            if (!cursor.TryRead(offset, out var key, out var value))
                            {
                                throw new InvalidDataException(
                                    $"Export truncado ou corrompido no offset {offset} (ordinal {ordinal})");
                            }

                            if (!key.SequenceEqual(index.Key(ordinal)))
                            {
                                throw new InvalidDataException(
                                    $"Índice não corresponde ao export no ordinal {ordinal}");
                            }

                            children.Clear();
                            ExtractChildHashes(value, children);

                            for (int c = 0; c < children.Count; c++)
                            {
                                Hash32 child = children[c];
                                int childOrdinal = index.Lookup(in child);
                                if (childOrdinal >= 0 && Claim(childOrdinal))
                                {
                                    discovered.Add(childOrdinal);
                                }
                            }
                        }

                        parts[ci] = discovered;
                    });
                }
                catch (AggregateException ae) when (ae.InnerException != null)
                {
                    ExceptionDispatchInfo.Capture(ae.InnerException).Throw();
                    throw; // inalcançável
                }

                var next = new List<int>();
                foreach (List<int> part in parts)
                {
                    if (part != null)
                    {
                        next.AddRange(part);
                    }
                }

                liveCount += next.Count;
                level++;

                logger.Information(
                    "✓ Nível {Level}: leu {Read:N0} nós | achou {New:N0} novos | {Live:N0} vivos | {Secs:F1}s",
                    level, size, next.Count, liveCount, levelStart.Elapsed.TotalSeconds);

                frontier = next;
            }

            live.Save(liveBitsFilePath);

            long bytes = live.Words.LongLength * 8;
            logger.Information(
                "✅ {Live:N0} vivos de {Total:N0} nós | bitset {Bytes:N0} bytes | {Levels} níveis",
                live.CountOnes(), live.Count, bytes, level);

            return new BfsResult
            {
                LiveNodes = live.CountOnes(),
                TotalLevels = level,
                TotalScanned = index.Count,
            };
        }

        /// <summary>Extrai child hashes do value (padrão Bencodex "32:" + 32 bytes).</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void ExtractChildHashes(ReadOnlySpan<byte> data, List<Hash32> outHashes)
        {
            const int Step = 3 + ExportFile.KeyLength; // 35
            if (data.Length < Step)
            {
                return;
            }

            ReadOnlySpan<byte> prefix = "32:"u8;
            int i = 0;
            while (i + Step <= data.Length)
            {
                int rel = data.Slice(i).IndexOf(prefix);
                if (rel < 0)
                {
                    return;
                }

                int at = i + rel;
                if (at + Step > data.Length)
                {
                    return;
                }

                outHashes.Add(new Hash32(data.Slice(at + 3, ExportFile.KeyLength)));
                i = at + Step;
            }
        }

        /// <summary>
        /// Comparação exata com um live_keys.bin gerado pelo BFS fixpoint antigo
        /// (validação em dados reais): toda chave do arquivo tem que estar viva no
        /// bitset e as contagens têm que bater.
        /// </summary>
        public static void CompareWithKeysFile(GcIndex index, LiveSet live, string liveKeysFile, ILogger logger)
        {
            long fromFile = 0;
            var buf = new byte[ExportFile.KeyLength];

            using (var fs = new FileStream(
                liveKeysFile, FileMode.Open, FileAccess.Read, FileShare.Read, 16 << 20, FileOptions.SequentialScan))
            {
                while (true)
                {
                    int read = 0;
                    while (read < buf.Length)
                    {
                        int r = fs.Read(buf, read, buf.Length - read);
                        if (r == 0)
                        {
                            break;
                        }

                        read += r;
                    }

                    if (read == 0)
                    {
                        break;
                    }

                    if (read != buf.Length)
                    {
                        throw new InvalidDataException($"live_keys truncado: {liveKeysFile}");
                    }

                    fromFile++;
                    var hash = new Hash32(buf);
                    int ordinal = index.Lookup(in hash);
                    if (ordinal < 0 || !live.Get(ordinal))
                    {
                        throw new InvalidDataException(
                            $"Chave do BFS antigo ausente no BFS novo: {Convert.ToHexString(buf, 0, 8)}");
                    }
                }
            }

            long fromBits = live.CountOnes();
            if (fromFile != fromBits)
            {
                throw new InvalidDataException($"Contagens diferem: antigo {fromFile:N0} vs novo {fromBits:N0}");
            }

            logger?.Information("✅ Conjuntos idênticos: {N:N0} nós vivos", fromBits);
        }
    }
}
