using System;
using System.Collections.Generic;
using System.Text;
using NineChronicles.Snapshot.GcPipeline;

namespace NineChronicles.Snapshot
{
    public static class GcScanTests
    {
        public static void RunTests()
        {
            Console.WriteLine("🧪 Executando testes unitários do GcScan (C#)...");

            TestKeyIndex();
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
