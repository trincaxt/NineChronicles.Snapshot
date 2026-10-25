using System;
using System.Diagnostics;
using System.IO;
using Libplanet.RocksDBStore;
using RocksDbSharp;
using Serilog;

namespace NineChronicles.Snapshot.GcPipeline
{
    /// <summary>
    /// Phase 3: escreve no destino apenas os nós vivos do export.
    ///
    /// Antes: copiava o states/ inteiro, carregava um HashSet&lt;string&gt; com 66M de hashes
    /// hex (~18 GB de RAM) e deletava o lixo in-place.
    ///
    /// Agora: varre o export uma vez (sequencial, pread) e usa o bitset de vivos
    /// (bit i = i-ésimo registro) direto no WriteBatch — sem HashSet, sem conversão hex.
    /// Como o export já contém só chaves de 32 bytes, o destino sai idêntico ao DB
    /// podado, com os mesmos formatos de SST (format_version 5 + tabela block-based).
    ///
    /// A varredura é por pread (ExportCursor), não mmap: mapear 66 GB faz o kernel contar
    /// as páginas no RSS do processo e a máquina inteira sofre (ver GcIndexedFilter).
    /// </summary>
    public class GcWriter
    {
        private const int BatchSize = 100_000;
        private const int KeyLength = ExportFile.KeyLength;

        private readonly ILogger _logger;

        public GcWriter(ILogger logger)
        {
            _logger = logger;
        }

        public WriteResult WritePrunedStates(
            string exportFilePath,
            string destStatesPath,
            string liveBitsFile)
        {
            var result = new WriteResult();

            // ═══════════════════════════════════════════════════════════
            // Step 1: Carregar o bitset de vivos (N bits, ~12 MB por 100M nós)
            // ═══════════════════════════════════════════════════════════
            var live = LiveSet.Load(liveBitsFile);
            _logger.Information(
                "📂 Live bits: {Live:N0} vivos de {Total:N0} ({Bytes:N0} bytes)",
                live.CountOnes(), live.Count, live.Words.Length * 8L);

            // ═══════════════════════════════════════════════════════════
            // Step 2: Criar o DB destino (format_version 5 = Libplanet)
            // ═══════════════════════════════════════════════════════════
            if (Directory.Exists(destStatesPath))
            {
                _logger.Warning("Destination already exists, deleting: {Path}", destStatesPath);
                Directory.Delete(destStatesPath, true);
            }

            Directory.CreateDirectory(destStatesPath);

            var writeStart = Stopwatch.StartNew();
            _logger.Information(
                "📝 Writing live nodes {Export} → {Dest}...",
                Path.GetFileName(exportFilePath), Path.GetFileName(destStatesPath));

            long exportLength = new FileInfo(exportFilePath).Length;
            {
                using var exportStream = new FileStream(
                    exportFilePath,
                    FileMode.Open,
                    FileAccess.Read,
                    FileShare.Read,
                    1,
                    FileOptions.SequentialScan);
                using var cursor = new ExportCursor(exportStream.SafeFileHandle, exportLength);
                using var db = RocksDb.Open(CreateDestOptions(), destStatesPath);
                using var batch = new WriteBatch();

                long offset = 0;
                long ordinal = 0;
                int inBatch = 0;

                while (offset < exportLength)
                {
                    long recordOffset = offset;
                    if (!cursor.TryRead(recordOffset, out var key, out var value))
                    {
                        throw new InvalidDataException(
                            $"Export truncado ou corrompido: registro incompleto no offset {recordOffset} de {exportLength} bytes");
                    }

                    offset = recordOffset + ExportFile.HeaderLength + value.Length;

                    result.TotalKeysScanned++;

                    if (live.Get(ordinal))
                    {
                        batch.Put(key.ToArray(), value.ToArray());
                        result.KeptKeys++;
                        inBatch++;

                        if (result.KeptKeys % 1_000_000 == 0)
                        {
                            _logger.Debug("   Wrote {Count}M live nodes...", result.KeptKeys / 1_000_000);
                        }
                    }
                    else
                    {
                        result.DeletedKeys++;
                    }

                    ordinal++;

                    if (inBatch >= BatchSize)
                    {
                        db.Write(batch);
                        batch.Clear();
                        inBatch = 0;
                    }
                }

                if (inBatch > 0)
                {
                    db.Write(batch);
                }

                // O bitset foi gerado para ESTE export: mesmo número de registros.
                if (ordinal != live.Count)
                {
                    throw new InvalidDataException(
                        $"Bitset de vivos ({live.Count:N0} bits) não corresponde ao export ({ordinal:N0} registros)");
                }

                _logger.Information(
                    "   ✓ Write complete: {Total:N0} scanned, {Kept:N0} kept, {Deleted:N0} deleted | {Time:F1} min",
                    result.TotalKeysScanned, result.KeptKeys, result.DeletedKeys,
                    writeStart.Elapsed.TotalMinutes);

                // ═══════════════════════════════════════════════════════
                // Step 3: Compactar uma única vez (bulk load)
                // ═══════════════════════════════════════════════════════
                if (result.KeptKeys > 0)
                {
                    _logger.Information("🗜️  Compacting database to reclaim space...");
                    var compactStart = Stopwatch.StartNew();

                    // range completo das chaves (32 bytes): [00..0, FF..FF]
                    var rangeStart = new byte[KeyLength];
                    var rangeEnd = new byte[KeyLength];
                    for (int i = 0; i < rangeEnd.Length; i++)
                    {
                        rangeEnd[i] = 0xFF;
                    }

                    db.CompactRange(rangeStart, rangeEnd);
                    _logger.Information("   ✓ Compaction complete: {Time:F1}s", compactStart.Elapsed.TotalSeconds);
                }
            }

            if (result.KeptKeys != result.TotalKeysScanned - result.DeletedKeys)
            {
                throw new InvalidOperationException("contagem inconsistente na fase de escrita");
            }

            // ═══════════════════════════════════════════════════════════
            // Step 4: O destino tem que abrir pelo Libplanet com a
            // contagem esperada (senão o snapshot sai quebrado)
            // ═══════════════════════════════════════════════════════════
            _logger.Information("🔍 Verifying destination DB with Libplanet...");
            var verifyStart = Stopwatch.StartNew();
            long keysInDb = 0;

            using (var store = new RocksDBKeyValueStore(destStatesPath))
            {
                foreach (var _ in store.ListKeys())
                {
                    keysInDb++;
                }
            }

            if (keysInDb != result.KeptKeys)
            {
                throw new InvalidDataException(
                    $"DB destino tem {keysInDb:N0} chaves, esperado {result.KeptKeys:N0}");
            }

            _logger.Information(
                "   ✓ Verified: {Keys:N0} keys | {Time:F1}s",
                keysInDb, verifyStart.Elapsed.TotalSeconds);

            if (result.TotalKeysScanned > 0)
            {
                _logger.Information(
                    "   ✓ Deletion complete: {Total:N0} total, {Deleted:N0} deleted, {Kept:N0} kept ({Percent:F1}% removed)",
                    result.TotalKeysScanned,
                    result.DeletedKeys,
                    result.KeptKeys,
                    result.DeletedKeys * 100.0 / result.TotalKeysScanned);
            }

            return result;
        }

        /// <summary>
        /// Opções do DB destino: mesmas do Libplanet + tuning de bulk write.
        /// format_version 5 é o que o Libplanet/Headless espera ler.
        /// </summary>
        private static DbOptions CreateDestOptions()
        {
            var tableOptions = new BlockBasedTableOptions()
                .SetFormatVersion(5);

            return new DbOptions()
                .SetCreateIfMissing()
                .SetBlockBasedTableFactory(tableOptions)
                // Compatibilidade com Libplanet
                .SetSoftPendingCompactionBytesLimit(1000000000000UL)
                .SetHardPendingCompactionBytesLimit(1038176821042UL)
                // Bulk write tunning
                .SetWriteBufferSize(256 * 1024 * 1024)
                .SetMaxWriteBufferNumber(6)
                .SetMinWriteBufferNumberToMerge(2)
                .SetMaxBackgroundCompactions(8)
                .SetTargetFileSizeBase(256 * 1024 * 1024)
                .SetLevel0FileNumCompactionTrigger(8)
                .SetLevel0SlowdownWritesTrigger(20)
                .SetLevel0StopWritesTrigger(36)
                .SetMaxOpenFiles(-1);
        }
    }
}
