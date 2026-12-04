using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Libplanet.Common;
using RocksDbSharp;
using Serilog;

namespace NineChronicles.Snapshot.GcPipeline
{
    /// <summary>
    /// Scan GC Pipeline (C#) — 3-Scan GC direto sobre RocksDB (zero arquivo temporário em disco).
    /// Espelha fielmente a arquitetura validada no Rust:
    ///   Varredura 1: Chaves ordenadas -> GcScanKeyIndex (12 B por chave em RAM nativa)
    ///   Varredura 2: Valores -> Grafo CSR (offsets + edges) + In-Memory Closure Check
    ///   BFS em RAM:  Marcação do LiveSet (1 bit por nó, bitset de 64 bits)
    ///   Varredura 3: Poda direta copiando nós vivos com WriteBatch
    ///
    /// Todas as leituras usam GetKeySpan/GetValueSpan (zero cópia). As varreduras 2 e 3 são
    /// pipelined: uma thread lê o RocksDB e as demais (Parallel.For) processam a janela, como
    /// o reader/rayon do Rust.
    /// </summary>
    public sealed unsafe class GcScanPipeline : IDisposable
    {
        // Janela da varredura 2: entradas e bytes de valor por janela.
        private const int WinEntries = 32_768;
        private const int WinBytes = 48 << 20;
        // Entradas por tarefa do Parallel.For dentro de uma janela.
        private const int SubEntries = 2_048;
        // Janelas/lotes em voo entre leitor e consumidor.
        private const int QueueDepth = 3;
        // Lote da varredura 3.
        private const int OutBatchEntries = 16_384;
        private const int OutBatchBytes = 16 << 20;

        private readonly ILogger _logger;

        public GcScanPipeline(ILogger logger)
        {
            _logger = logger;
        }

        private sealed class ScanWindow
        {
            public int First;
            public int Count;
            public int DataLength;
            public readonly byte[] Keys = new byte[WinEntries * 32];
            public readonly int[] Ends = new int[WinEntries];
            public byte[] Data = new byte[WinBytes];

            public void Reset(int first)
            {
                First = first;
                Count = 0;
                DataLength = 0;
            }

            public void EnsureDataCapacity(int needed)
            {
                if (needed <= Data.Length)
                {
                    return;
                }

                int capacity = Data.Length;
                while (capacity < needed)
                {
                    capacity = capacity > int.MaxValue / 2 ? int.MaxValue : capacity * 2;
                }

                Array.Resize(ref Data, capacity);
            }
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
                    ReadOnlySpan<byte> keySpan = it.GetKeySpan();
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

            if (totalKeys >= int.MaxValue)
            {
                result.ErrorMessage = $"{int.MaxValue:N0}+ chaves: ordinais de 32 bits não bastam";
                return result;
            }

            // ═══════════════════════════════════════════════════════════════
            // VARREDURA 2: Grafo CSR + In-Memory Closure Check (pipelined + paralelo)
            // ═══════════════════════════════════════════════════════════════
            _logger.Information("🕸️ [Varredura 2/3] Construindo Grafo CSR em memória com parser Bencodex...");
            var scan2Sw = Stopwatch.StartNew();

            long* offsets = (long*)NativeMemory.Alloc((nuint)(totalKeys + 1), sizeof(long));
            offsets[0] = 0;

            // Estimativa de arestas: ~3.3 arestas por nó
            long initialEdgeCapacity = Math.Min(totalKeys * 3, int.MaxValue / 4);
            if (initialEdgeCapacity < 1024)
            {
                initialEdgeCapacity = 1024;
            }

            int* edges = (int*)NativeMemory.Alloc((nuint)initialEdgeCapacity, sizeof(int));
            long edgeCapacity = initialEdgeCapacity;
            long edgeCount = 0;
            long seenOrdinal = 0;

            try
            {
                using var scan2Cts = new CancellationTokenSource();
                using var free = new BlockingCollection<ScanWindow>(QueueDepth);
                using var full = new BlockingCollection<ScanWindow>(QueueDepth);
                for (int i = 0; i < QueueDepth; i++)
                {
                    free.Add(new ScanWindow());
                }

                Task readerTask = Task.Factory.StartNew(
                    () =>
                    {
                        try
                        {
                            using var srcDb = OpenReadOnlyDb(sourceStatesPath);
                            using var it = srcDb.NewIterator(readOptions: readOptions);
                            it.SeekToFirst();

                            ScanWindow win = free.Take(scan2Cts.Token);
                            win.Reset(0);

                            while (it.Valid())
                            {
                                ReadOnlySpan<byte> keySpan = it.GetKeySpan();
                                if (keySpan.Length == 32)
                                {
                                    ReadOnlySpan<byte> valSpan = it.GetValueSpan();

                                    if (win.Count == WinEntries)
                                    {
                                        int nextFirst = win.First + win.Count;
                                        full.Add(win, scan2Cts.Token);
                                        win = free.Take(scan2Cts.Token);
                                        win.Reset(nextFirst);
                                    }

                                    win.EnsureDataCapacity(win.DataLength + valSpan.Length);
                                    keySpan.CopyTo(win.Keys.AsSpan(win.Count * 32, 32));
                                    valSpan.CopyTo(win.Data.AsSpan(win.DataLength));
                                    win.DataLength += valSpan.Length;
                                    win.Ends[win.Count] = win.DataLength;
                                    win.Count++;

                                    if (win.DataLength >= WinBytes)
                                    {
                                        int nextFirst = win.First + win.Count;
                                        full.Add(win, scan2Cts.Token);
                                        win = free.Take(scan2Cts.Token);
                                        win.Reset(nextFirst);
                                    }
                                }

                                it.Next();
                            }

                            if (win.Count > 0)
                            {
                                full.Add(win, scan2Cts.Token);
                            }
                        }
                        catch (OperationCanceledException)
                        {
                            // Consumidor abortou: encerra a leitura.
                        }
                        finally
                        {
                            full.CompleteAdding();
                        }
                    },
                    TaskCreationOptions.LongRunning);

                Exception scan2Error = null;
                try
                {
                    foreach (ScanWindow win in full.GetConsumingEnumerable())
                    {
                        try
                        {
                            if (win.First != seenOrdinal)
                            {
                                throw new InvalidDataException(
                                    $"Janela fora de ordem (esperava ordinal {seenOrdinal}, veio {win.First}).");
                            }

                            if (win.First + (long)win.Count > totalKeys)
                            {
                                throw new InvalidDataException(
                                    $"A varredura 2 viu mais entradas que a varredura 1 (janela em {win.First} com {win.Count}): " +
                                    "o DB mudou entre as varreduras?");
                            }

                            int m = win.Count;
                            int chunks = (m + SubEntries - 1) / SubEntries;
                            var partEdges = new List<int>[chunks];
                            var partCounts = new int[chunks][];

                            try
                            {
                                Parallel.For(0, chunks, ci =>
                                {
                                    int from = ci * SubEntries;
                                    int to = Math.Min(from + SubEntries, m);
                                    var es = new List<int>(256);
                                    var counts = new int[to - from];
                                    var children = new List<Hash32>(32);
                                    int bucket = index.BucketOf(win.First + from);
                                    Span<byte> childBytes = stackalloc byte[32];

                                    for (int i = from; i < to; i++)
                                    {
                                        int ordinal = win.First + i;
                                        bucket = index.AdvanceBucket(bucket, ordinal);

                                        ReadOnlySpan<byte> key = win.Keys.AsSpan(i * 32, 32);
                                        if (!index.Matches(bucket, ordinal, key))
                                        {
                                            throw new InvalidDataException(
                                                $"A varredura 2 divergiu da varredura 1 no ordinal {ordinal}: " +
                                                "o DB mudou entre as varreduras?");
                                        }

                                        int start = i == 0 ? 0 : win.Ends[i - 1];
                                        ReadOnlySpan<byte> value = win.Data.AsSpan(start, win.Ends[i] - start);
                                        children.Clear();
                                        NodeShape shape = GcScanNodeRefs.ExtractTrieRefs(value, children);

                                        int before = es.Count;
                                        for (int c = 0; c < children.Count; c++)
                                        {
                                            children[c].CopyTo(childBytes);

                                            if (GcScanNodeRefs.IsEmptyRootHash(childBytes))
                                            {
                                                continue; // Conta vazia legítima do Libplanet
                                            }

                                            if (index.TryLookup(childBytes, out uint childOrd))
                                            {
                                                es.Add((int)childOrd);
                                            }
                                            else if (shape == NodeShape.Full || shape == NodeShape.Short)
                                            {
                                                // Inconsistência fatal no trie estrutural detectada na RAM!
                                                throw new InvalidDataException(
                                                    $"Inconsistência no Merkle Trie detectada na RAM: filho {Convert.ToHexString(childBytes)} " +
                                                    $"referenciado pelo nó {Convert.ToHexString(key)} (ordinal {ordinal}, formato {shape}) não existe no banco!");
                                            }
                                        }

                                        counts[i - from] = es.Count - before;
                                    }

                                    partEdges[ci] = es;
                                    partCounts[ci] = counts;
                                });
                            }
                            catch (AggregateException ae) when (ae.InnerException != null)
                            {
                                ExceptionDispatchInfo.Capture(ae.InnerException).Throw();
                                throw; // inalcançável
                            }

                            for (int ci = 0; ci < chunks; ci++)
                            {
                                List<int> es = partEdges[ci];
                                if (edgeCount + es.Count > edgeCapacity)
                                {
                                    long newCapacity = edgeCapacity;
                                    long needed = edgeCount + es.Count;
                                    while (newCapacity < needed)
                                    {
                                        newCapacity += (newCapacity / 2) + 1;
                                    }

                                    edges = (int*)NativeMemory.Realloc(edges, (nuint)(newCapacity * sizeof(int)));
                                    edgeCapacity = newCapacity;
                                }

                                int[] counts = partCounts[ci];
                                for (int k = 0; k < counts.Length; k++)
                                {
                                    edgeCount += counts[k];
                                    offsets[++seenOrdinal] = edgeCount;
                                }

                                if (es.Count > 0)
                                {
                                    CollectionsMarshal.AsSpan(es).CopyTo(
                                        new Span<int>(edges + (edgeCount - es.Count), es.Count));
                                }
                            }

                            if (seenOrdinal % 20_000_000 < m)
                            {
                                _logger.Information("   [varredura 2: grafo] {Count:N0}M nós analisados ({Edges:N0}M arestas)...",
                                    seenOrdinal / 1_000_000, edgeCount / 1_000_000);
                            }
                        }
                        finally
                        {
                            free.Add(win);
                        }
                    }
                }
                catch (Exception e)
                {
                    scan2Error = e;
                    scan2Cts.Cancel();
                }
                finally
                {
                    try
                    {
                        readerTask.GetAwaiter().GetResult();
                    }
                    catch (OperationCanceledException)
                    {
                    }
                    catch (Exception e)
                    {
                        scan2Error ??= e;
                    }
                }

                if (scan2Error != null)
                {
                    ExceptionDispatchInfo.Capture(scan2Error).Throw();
                }

                if (seenOrdinal != totalKeys)
                {
                    throw new InvalidDataException(
                        $"A varredura 2 viu {seenOrdinal:N0} entradas e a varredura 1 viu {totalKeys:N0}: " +
                        "o DB mudou entre as varreduras?");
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

                var live = new LiveSet(totalKeys);
                var rootOrds = new List<int>(stateRootHashes is ICollection<HashDigest<SHA256>> c ? c.Count : 8);

                foreach (HashDigest<SHA256> rootHash in stateRootHashes)
                {
                    byte[] rootBytes = rootHash.ToByteArray();
                    if (index.TryLookup(rootBytes, out uint rootOrd))
                    {
                        rootOrds.Add((int)rootOrd);
                    }
                    else
                    {
                        _logger.Warning("   ⚠️ Raiz de estado {Hash} não encontrada no banco!", rootHash);
                    }
                }

                if (rootOrds.Count == 0)
                {
                    throw new InvalidOperationException("Nenhuma raiz de estado encontrada no banco: abortando antes da poda!");
                }

                long liveCount = GcScanBfs.Run(
                    new ReadOnlySpan<long>(offsets, (int)(totalKeys + 1)),
                    new ReadOnlySpan<int>(edges, (int)edgeCount),
                    rootOrds,
                    live,
                    _logger,
                    out int levels);

                bfsSw.Stop();
                result.BfsSeconds = bfsSw.Elapsed.TotalSeconds;
                result.LiveNodes = liveCount;
                result.DeletedNodes = totalKeys - liveCount;

                _logger.Information("   ✓ BFS concluído em {Secs:F1}s: {Live:N0} nós vivos ({Pct:F1}%), {Dead:N0} mortos ({Levels} níveis)",
                    bfsSw.Elapsed.TotalSeconds, liveCount, (liveCount * 100.0) / totalKeys, result.DeletedNodes, levels);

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

                if (Directory.Exists(destStatesPath))
                {
                    _logger.Warning("   Destino já existe, apagando: {Path}", destStatesPath);
                    Directory.Delete(destStatesPath, recursive: true);
                }

                Directory.CreateDirectory(destStatesPath);
                var writeOptions = new WriteOptions().SetSync(false).DisableWal(1);

                using (var destDb = OpenBulkWriteDb(destStatesPath))
                using (var srcDb = OpenReadOnlyDb(sourceStatesPath))
                using (var it = srcDb.NewIterator(readOptions: readOptions))
                {
                    using var batches = new BlockingCollection<WriteBatch>(QueueDepth);
                    using var scan3Cts = new CancellationTokenSource();

                    Task writerTask = Task.Factory.StartNew(
                        () =>
                        {
                            try
                            {
                                foreach (WriteBatch batch in batches.GetConsumingEnumerable())
                                {
                                    try
                                    {
                                        destDb.Write(batch, writeOptions);
                                    }
                                    finally
                                    {
                                        batch.Dispose();
                                    }
                                }
                            }
                            catch (Exception)
                            {
                                scan3Cts.Cancel();
                                throw;
                            }
                        },
                        TaskCreationOptions.LongRunning);

                    long written = 0;
                    int currentOrd = 0;
                    int bucket = 0;
                    long[] liveWords = live.Words;
                    WriteBatch current = new WriteBatch();
                    int currentItems = 0;
                    int currentBytes = 0;
                    Exception scan3Error = null;

                    try
                    {
                        it.SeekToFirst();
                        while (it.Valid())
                        {
                            ReadOnlySpan<byte> keySpan = it.GetKeySpan();
                            if (keySpan.Length == 32)
                            {
                                if (currentOrd >= totalKeys)
                                {
                                    throw new InvalidDataException(
                                        $"A varredura 3 viu mais entradas que a varredura 1 (ordinal {currentOrd}): " +
                                        "o DB mudou entre as varreduras?");
                                }

                                bucket = index.AdvanceBucket(bucket, currentOrd);
                                if (!index.Matches(bucket, currentOrd, keySpan))
                                {
                                    throw new InvalidDataException(
                                        $"A varredura 3 divergiu da varredura 1 no ordinal {currentOrd}: " +
                                        "o DB mudou entre as varreduras?");
                                }

                                if ((liveWords[currentOrd >> 6] & (1L << (currentOrd & 63))) != 0)
                                {
                                    ReadOnlySpan<byte> valSpan = it.GetValueSpan();
                                    current.Put(keySpan, valSpan);
                                    currentItems++;
                                    currentBytes += 32 + valSpan.Length;
                                    written++;

                                    if (currentItems >= OutBatchEntries || currentBytes >= OutBatchBytes)
                                    {
                                        batches.Add(current, scan3Cts.Token);
                                        current = new WriteBatch();
                                        currentItems = 0;
                                        currentBytes = 0;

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

                        if (currentItems > 0)
                        {
                            batches.Add(current, scan3Cts.Token);
                            current = null;
                        }
                    }
                    catch (OperationCanceledException)
                    {
                        // O writer falhou e cancelou a leitura; o erro real vem do writerTask.
                    }
                    catch (Exception e)
                    {
                        scan3Error = e;
                        scan3Cts.Cancel();
                    }
                    finally
                    {
                        current?.Dispose();
                        batches.CompleteAdding();

                        try
                        {
                            writerTask.GetAwaiter().GetResult();
                        }
                        catch (OperationCanceledException)
                        {
                        }
                        catch (Exception e)
                        {
                            scan3Error ??= e;
                        }

                        if (scan3Error != null)
                        {
                            ExceptionDispatchInfo.Capture(scan3Error).Throw();
                        }
                    }

                    if (currentOrd != totalKeys)
                    {
                        throw new InvalidDataException(
                            $"A varredura 3 viu {currentOrd:N0} entradas e a varredura 1 viu {totalKeys:N0}.");
                    }

                    if (written != liveCount)
                    {
                        throw new InvalidDataException(
                            $"Copiou {written:N0} entradas, mas o BFS marcou {liveCount:N0} vivas.");
                    }

                    // Flush final e compactação única (bulk load), como no Rust.
                    destDb.Flush(new FlushOptions().SetWaitForFlush(true));
                    destDb.CompactRange((byte[])null, (byte[])null);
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
                    result.TotalMinutes, result.Phase1Minutes, result.Phase2Minutes, result.BfsSeconds, result.Phase3Minutes);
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
                .SetMaxOpenFiles(500)
                .SetAdviseRandomOnOpen(false);

            var blockOpts = new BlockBasedTableOptions()
                .SetFormatVersion(5);
            options.SetBlockBasedTableFactory(blockOpts);

            return RocksDb.OpenReadOnly(options, path, false);
        }

        private static RocksDb OpenBulkWriteDb(string path)
        {
            // Mesmas opções do RocksSink do Rust (gc_scan_rocks.rs): bulk load com
            // auto-compaction desligada, WAL desligado e uma compactação única no fim.
            var options = new DbOptions()
                .SetCreateIfMissing(true)
                .SetMaxOpenFiles(-1)
                .SetSoftPendingCompactionBytesLimit(1_000_000_000_000UL)
                .SetHardPendingCompactionBytesLimit(1_038_176_821_042UL)
                .SetWriteBufferSize(256UL * 1024 * 1024)
                .SetMaxWriteBufferNumber(6)
                .SetMinWriteBufferNumberToMerge(2)
                .SetLevel0FileNumCompactionTrigger(8)
                .SetLevel0SlowdownWritesTrigger(20)
                .SetLevel0StopWritesTrigger(36)
                .SetTargetFileSizeBase(256UL * 1024 * 1024)
                .SetCompression(Compression.Lz4)
                .SetMaxBackgroundCompactions(8)
                .SetDisableAutoCompactions(1)
                .SetAdviseRandomOnOpen(false);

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
