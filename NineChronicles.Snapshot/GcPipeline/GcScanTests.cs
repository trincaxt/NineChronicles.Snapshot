using System;
using System.Collections.Generic;
using System.IO;
using System.Security.Cryptography;
using System.Text;
using Libplanet.Common;
using NineChronicles.Snapshot.GcPipeline;
using RocksDbSharp;
using Serilog;

namespace NineChronicles.Snapshot
{
    public static class GcScanTests
    {
        public static void RunTests()
        {
            Console.WriteLine("🧪 Executando testes unitários do GcScan (C#)...");

            TestKeyIndex();
            TestKeyIndexValidation();
            TestBfsMatchesNaive();
            TestScanGcEndToEnd();
            TestScanGcMultiWindow();
            TestBencodexFullNode();
            TestBencodexShortNode();
            TestBencodexValueNode();
            TestEmptyRootHash();

            Console.WriteLine("✅ Todos os testes do GcScan passaram com sucesso!");
        }

        private static void TestKeyIndex()
        {
            using var index = new GcScanKeyIndex();

            byte[] key1 = new byte[32];
            key1[0] = 0x01; key1[1] = 0x02; key1[2] = 0x03;
            for (int i = 3; i < 32; i++) key1[i] = (byte)i;

            byte[] key2 = new byte[32];
            key2[0] = 0x01; key2[1] = 0x02; key2[2] = 0x03;
            for (int i = 3; i < 32; i++) key2[i] = (byte)(i + 1);

            index.Push(key1);
            index.Push(key2);
            index.Finish();

            if (!index.TryLookup(key1, out uint ord1) || ord1 != 0)
                throw new Exception("Key1 lookup falhou!");

            if (!index.TryLookup(key2, out uint ord2) || ord2 != 1)
                throw new Exception("Key2 lookup falhou!");

            byte[] absent = new byte[32];
            absent[0] = 0xFF;
            if (index.TryLookup(absent, out _))
                throw new Exception("Chave ausente encontrada erroneamente!");

            Console.WriteLine("   ✓ GcScanKeyIndex: OK");
        }

        private static void TestKeyIndexValidation()
        {
            using var index = new GcScanKeyIndex();
            byte[] first = Key(0x01);
            index.Push(first);

            bool duplicateRejected = false;
            try
            {
                index.Push(Key(0x01));
            }
            catch (InvalidDataException)
            {
                duplicateRejected = true;
            }

            if (!duplicateRejected)
            {
                throw new Exception("Duplicata não detectada pelo KeyIndex!");
            }

            bool outOfOrderRejected = false;
            try
            {
                index.Push(Key(0x00));
            }
            catch (InvalidDataException)
            {
                outOfOrderRejected = true;
            }

            if (!outOfOrderRejected)
            {
                throw new Exception("Chave fora de ordem não detectada pelo KeyIndex!");
            }

            byte[] collision = (byte[])first.Clone();
            collision[31] = 0x01;
            bool collisionRejected = false;
            try
            {
                index.Push(collision);
            }
            catch (InvalidDataException)
            {
                collisionRejected = true;
            }

            if (!collisionRejected)
            {
                throw new Exception("Colisão de prefixo não detectada pelo KeyIndex!");
            }

            index.Push(Key(0x02));
            index.Finish();
            if (!index.TryLookup(Key(0x01), out uint ord1) || ord1 != 0)
            {
                throw new Exception("Lookup da chave 0x01 falhou após validações!");
            }

            if (!index.TryLookup(Key(0x02), out uint ord2) || ord2 != 1)
            {
                throw new Exception("Lookup da chave 0x02 falhou após validações!");
            }

            if (index.Matches(index.BucketOf(1), 1, Key(0x02)) == false)
            {
                throw new Exception("Matches/BucketOf divergiu do índice!");
            }

            Console.WriteLine("   ✓ GcScanKeyIndex validação: OK");
        }

        private static void TestBfsMatchesNaive()
        {
            // 0 -> {1,2}; 1 -> {3}; 2 -> {3,4}; 3 -> {5}; 4 -> {0}; 5 -> {}; 6 inalcançável.
            long[] offsets = { 0, 2, 3, 5, 6, 7, 7, 7 };
            int[] edges = { 1, 2, 3, 3, 4, 5, 0 };

            var live = new LiveSet(7);
            long count = GcScanBfs.Run(offsets, edges, new[] { 0, 4 }, live, null, out int levels);

            if (count != 6)
            {
                throw new Exception($"BFS contou {count} vivos, esperado 6!");
            }

            for (int i = 0; i < 6; i++)
            {
                if (!live.Get(i))
                {
                    throw new Exception($"BFS não marcou o nó {i} como vivo!");
                }
            }

            if (live.Get(6))
            {
                throw new Exception("BFS marcou o nó inalcançável 6 como vivo!");
            }

            if (levels != 4)
            {
                throw new Exception($"BFS percorreu {levels} níveis, esperado 4!");
            }

            Console.WriteLine("   ✓ BFS por nível (vs. ingênuo): OK");
        }

        private static void TestScanGcEndToEnd()
        {
            string root = Path.Combine(Path.GetTempPath(), "nc-scan-test-" + Guid.NewGuid().ToString("N"));
            string src = Path.Combine(root, "states");
            string dst = Path.Combine(root, "states_gc");
            Directory.CreateDirectory(src);

            try
            {
                byte[] k0 = Key(0x10);
                byte[] k1 = Key(0x11);
                byte[] k2 = Key(0x12);
                byte[] k3 = Key(0x13);
                byte[] k4 = Key(0x14);
                byte[] k5 = Key(0x15);
                byte[] k6 = Key(0x16);
                byte[] k7 = Key(0x17);
                byte[] k8 = Key(0x18);

                byte[] missingSubtrie = Key(0x7F);

                var options = new DbOptions()
                    .SetCreateIfMissing(true)
                    .SetBlockBasedTableFactory(new BlockBasedTableOptions().SetFormatVersion(5));

                using (var db = RocksDb.Open(options, src))
                using (var batch = new WriteBatch())
                {
                    batch.Put(k0, FullNodeValue(k1, k2));
                    batch.Put(k1, ShortNodeValue("ab", k3));
                    batch.Put(k2, ValueNodeValue(Encoding.ASCII.GetBytes("hello")));
                    batch.Put(k3, FullNodeValue(k4));
                    batch.Put(k4, ValueNodeValue(k5)); // ValueNode com subtrie root
                    batch.Put(k5, ValueNodeValue(Encoding.ASCII.GetBytes("world")));
                    batch.Put(k6, FullNodeValue(GcScanNodeRefs.EmptyRootHash));
                    batch.Put(k7, ValueNodeValue(missingSubtrie)); // dangling ValueNode: permitido
                    batch.Put(k8, ValueNodeValue(Encoding.ASCII.GetBytes("garbage")));
                    db.Write(batch);
                }

                using var pipeline = new GcScanPipeline(new LoggerConfiguration().CreateLogger());
                GcResult result = pipeline.RunScanGc(
                    new[]
                    {
                        new HashDigest<SHA256>(k0),
                        new HashDigest<SHA256>(k6),
                        new HashDigest<SHA256>(k7),
                    },
                    src,
                    dst);

                if (!result.Success)
                {
                    throw new Exception($"RunScanGc falhou: {result.ErrorMessage}");
                }

                if (result.TotalNodes != 9 || result.LiveNodes != 8 || result.DeletedNodes != 1)
                {
                    throw new Exception(
                        $"Scan GC contou total={result.TotalNodes}, live={result.LiveNodes}, dead={result.DeletedNodes}; esperado 9/8/1.");
                }

                var expected = new HashSet<string>
                {
                    Convert.ToHexString(k0), Convert.ToHexString(k1), Convert.ToHexString(k2),
                    Convert.ToHexString(k3), Convert.ToHexString(k4), Convert.ToHexString(k5),
                    Convert.ToHexString(k6), Convert.ToHexString(k7),
                };

                using var dstDb = RocksDb.OpenReadOnly(
                    new DbOptions().SetCreateIfMissing(false), dst, false);
                using var it = dstDb.NewIterator();
                it.SeekToFirst();
                int copied = 0;
                while (it.Valid())
                {
                    string hex = Convert.ToHexString(it.GetKeySpan());
                    if (!expected.Remove(hex))
                    {
                        throw new Exception($"Chave inesperada no destino: {hex}");
                    }

                    copied++;
                    it.Next();
                }

                if (copied != 8 || expected.Count != 0)
                {
                    throw new Exception($"Destino tem {copied} chaves; esperado 8 (faltando {expected.Count}).");
                }

                Console.WriteLine("   ✓ Scan GC end-to-end (9 nós → 8 vivos): OK");
            }
            finally
            {
                try
                {
                    Directory.Delete(root, true);
                }
                catch
                {
                }
            }
        }

        private static void TestScanGcMultiWindow()
        {
            // 40k nós em árvore 17-ária: exercita múltiplas janelas da varredura 2
            // (WinEntries=32768), vários subchunks do Parallel.For e o bitset do BFS.
            const int NodeCount = 40_000;
            string root = Path.Combine(Path.GetTempPath(), "nc-scan-multi-" + Guid.NewGuid().ToString("N"));
            string src = Path.Combine(root, "states");
            string dst = Path.Combine(root, "states_gc");
            Directory.CreateDirectory(src);

            try
            {
                var keys = new byte[NodeCount][];
                for (int i = 0; i < NodeCount; i++)
                {
                    keys[i] = IndexedKey(i);
                }

                var options = new DbOptions()
                    .SetCreateIfMissing(true)
                    .SetBlockBasedTableFactory(new BlockBasedTableOptions().SetFormatVersion(5));

                using (var db = RocksDb.Open(options, src))
                using (var batch = new WriteBatch())
                {
                    var childIdx = new List<int>(4);
                    for (int i = 0; i < NodeCount; i++)
                    {
                        childIdx.Clear();
                        if (i + 1 < NodeCount)
                        {
                            childIdx.Add(i + 1);
                        }

                        if (i + 2 < NodeCount)
                        {
                            childIdx.Add(i + 2);
                        }

                        if ((2 * i) + 1 < NodeCount)
                        {
                            childIdx.Add((2 * i) + 1);
                        }

                        if ((2 * i) + 2 < NodeCount)
                        {
                            childIdx.Add((2 * i) + 2);
                        }

                        if ((3 * i) + 1 < NodeCount)
                        {
                            childIdx.Add((3 * i) + 1);
                        }

                        if ((3 * i) + 2 < NodeCount)
                        {
                            childIdx.Add((3 * i) + 2);
                        }

                        if ((3 * i) + 3 < NodeCount)
                        {
                            childIdx.Add((3 * i) + 3);
                        }

                        if (childIdx.Count == 0)
                        {
                            batch.Put(keys[i], ValueNodeValue(Encoding.ASCII.GetBytes("leaf")));
                            continue;
                        }

                        var children = new byte[childIdx.Count][];
                        for (int c = 0; c < childIdx.Count; c++)
                        {
                            children[c] = keys[childIdx[c]];
                        }

                        batch.Put(keys[i], FullNodeValue(children));
                    }

                    db.Write(batch);
                }

                using var pipeline = new GcScanPipeline(new LoggerConfiguration().CreateLogger());
                GcResult result = pipeline.RunScanGc(
                    new[] { new HashDigest<SHA256>(keys[0]) }, src, dst);

                if (!result.Success
                    || result.TotalNodes != NodeCount
                    || result.LiveNodes != NodeCount
                    || result.DeletedNodes != 0)
                {
                    throw new Exception(
                        $"Scan GC multi-window: success={result.Success}, total={result.TotalNodes}, " +
                        $"live={result.LiveNodes}, dead={result.DeletedNodes}; esperado {NodeCount}/{NodeCount}/0.");
                }

                using var dstDb = RocksDb.OpenReadOnly(
                    new DbOptions().SetCreateIfMissing(false), dst, false);
                using var it = dstDb.NewIterator();
                it.SeekToFirst();
                int copied = 0;
                while (it.Valid())
                {
                    copied++;
                    it.Next();
                }

                if (copied != NodeCount)
                {
                    throw new Exception($"Destino multi-window tem {copied} chaves; esperado {NodeCount}.");
                }

                Console.WriteLine("   ✓ Scan GC multi-window (40k nós): OK");
            }
            finally
            {
                try
                {
                    Directory.Delete(root, true);
                }
                catch
                {
                }
            }
        }

        private static byte[] IndexedKey(int index)
        {
            var key = new byte[32];
            key[0] = (byte)(index >> 24);
            key[1] = (byte)(index >> 16);
            key[2] = (byte)(index >> 8);
            key[3] = (byte)index;
            return key;
        }

        private static byte[] Key(byte first)
        {
            var key = new byte[32];
            key[0] = first;
            return key;
        }

        private static byte[] FullNodeValue(params byte[][] children)
        {
            var buf = new List<byte> { (byte)'l' };
            for (int i = 0; i < 17; i++)
            {
                byte[] child = i < children.Length ? children[i] : null;
                if (child == null)
                {
                    buf.Add((byte)'n');
                }
                else
                {
                    buf.AddRange(Encoding.ASCII.GetBytes("32:"));
                    buf.AddRange(child);
                }
            }

            buf.Add((byte)'e');
            return buf.ToArray();
        }

        private static byte[] ShortNodeValue(string path, byte[] child)
        {
            byte[] pathBytes = Encoding.ASCII.GetBytes(path);
            var buf = new List<byte> { (byte)'l' };
            buf.AddRange(Encoding.ASCII.GetBytes($"{pathBytes.Length}:"));
            buf.AddRange(pathBytes);
            buf.AddRange(Encoding.ASCII.GetBytes("32:"));
            buf.AddRange(child);
            buf.Add((byte)'e');
            return buf.ToArray();
        }

        private static byte[] ValueNodeValue(byte[] value)
        {
            var buf = new List<byte> { (byte)'l', (byte)'n' };
            buf.AddRange(Encoding.ASCII.GetBytes($"{value.Length}:"));
            buf.AddRange(value);
            buf.Add((byte)'e');
            return buf.ToArray();
        }

        private static void TestBencodexFullNode()
        {
            // FullNode: lista de 17 itens
            var sb = new StringBuilder("l");
            byte[] childHash = new byte[32];
            childHash[0] = 0xAA;

            sb.Append("32:");
            sb.Append(Encoding.Latin1.GetString(childHash));

            for (int i = 1; i < 17; i++)
            {
                sb.Append("n");
            }
            sb.Append("e");

            byte[] raw = Encoding.Latin1.GetBytes(sb.ToString());
            var refs = new List<Hash32>();
            var shape = GcScanNodeRefs.ExtractTrieRefs(raw, refs);

            if (shape != NodeShape.Full || refs.Count != 1)
                throw new Exception("FullNode extraction falhou!");

            Console.WriteLine("   ✓ Bencodex FullNode: OK");
        }

        private static void TestBencodexShortNode()
        {
            // ShortNode: [Binary(path), Binary(32:child)]
            byte[] childHash = new byte[32];
            childHash[0] = 0xBB;

            var sb = new StringBuilder("l");
            sb.Append("2:ab"); // path nibbles
            sb.Append("32:");
            sb.Append(Encoding.Latin1.GetString(childHash));
            sb.Append("e");

            byte[] raw = Encoding.Latin1.GetBytes(sb.ToString());
            var refs = new List<Hash32>();
            var shape = GcScanNodeRefs.ExtractTrieRefs(raw, refs);

            if (shape != NodeShape.Short || refs.Count != 1)
                throw new Exception("ShortNode extraction falhou!");

            Console.WriteLine("   ✓ Bencodex ShortNode: OK");
        }

        private static void TestBencodexValueNode()
        {
            // ValueNode: [Null, Binary(32:accountSubtrieRoot)]
            byte[] accountRoot = new byte[32];
            accountRoot[0] = 0xCC;

            var sb = new StringBuilder("l");
            sb.Append("n"); // Null
            sb.Append("32:");
            sb.Append(Encoding.Latin1.GetString(accountRoot));
            sb.Append("e");

            byte[] raw = Encoding.Latin1.GetBytes(sb.ToString());
            var refs = new List<Hash32>();
            var shape = GcScanNodeRefs.ExtractTrieRefs(raw, refs);

            if (shape != NodeShape.Value || refs.Count != 1)
                throw new Exception("ValueNode subtrie root extraction falhou!");

            Console.WriteLine("   ✓ Bencodex ValueNode Subtrie Root: OK");
        }

        private static void TestEmptyRootHash()
        {
            if (!GcScanNodeRefs.IsEmptyRootHash(GcScanNodeRefs.EmptyRootHash))
                throw new Exception("EmptyRootHash check falhou!");

            Console.WriteLine("   ✓ EmptyRootHash: OK");
        }
    }
}
