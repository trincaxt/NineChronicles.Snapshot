# GC Pipeline - 5x Faster State Pruning for NineChronicles

## 🎯 Overview

This GC (Garbage Collection) Pipeline replaces the slow `CopyStates()` method with a 3-phase optimized approach that is **5x faster** and removes **67% of garbage nodes**.

### Performance Comparison

| Method           | Time    | Final Size | Garbage Removed |
|------------------|---------|------------|-----------------|
| CopyStates (old) | ~20h    | 68 GB      | 0% (copies all) |
| **GC Pipeline**  | **~4h** | **20 GB**  | **67% removed** |

**Result: 5x speedup + 70% space savings!**

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────┐
│           GcPipeline.cs (Orchestrator)              │
└─────────────────────────────────────────────────────┘
         │                  │                  │
         ▼                  ▼                  ▼
   ┌──────────┐      ┌──────────┐      ┌──────────┐
   │ Phase 1  │      │ Phase 2  │      │ Phase 3  │
   │  Export  │  →   │   BFS    │  →   │  Write   │
   └──────────┘      └──────────┘      └──────────┘
   GcExporter.cs   GcIndex.cs        GcWriter.cs
   (~43 min)       (BFS indexado)     (~37 min)
   181 GB + 8 GB   12 MB bitset       20 GB final
```

### Phase 1: Export (GcExporter.cs)
- Exports all KV pairs from states/ RocksDB to binary file
- Format: `[key:32b][val_len:4b][val:Nb]` repeated
- Também grava o índice `states_export.idx` (40 B por nó: `[key:32b][offset:8b]`), em paralelo
- Time: ~43 min
- Output: ~181 GB temp file + ~8 GB de índice (201M nós)

### Phase 2: BFS indexado (GcIndex.cs)
- Como o RocksDB entrega as chaves em ordem crescente, o ordinal (posição no export) é a
  própria ordem por hash — dá lookup hash→offset sem hashmaps
- BFS por nível: ordena a fronteira por ordinal (= por offset), lê só esses registros do
  export em paralelo e marca os filhos num bitset atômico
- Leitura por `pread` (`ExportCursor`, janela de 8 KB por thread), **não** mmap: mapear 66 GB
  faz o kernel contar as páginas no RSS do processo (~24 GB num host de 29 GB), que entra em
  reclaim/swap e derruba de 260 mil para 15 mil nós/s. Com `pread` o pico fica em ~3,8 GB e o
  tempo total é o mesmo (medido no states real: 455 s nos dois, bitset idêntico)
- Output: ~12 MB de bitset por 100M nós (contra ~18 GB de `HashSet<string>` com hex)

### Phase 3: Write (GcWriter.cs)
- Varre o export uma vez (sequencial, também por `pread`, sem mmap) e escreve no DB destino
  só os registros marcados no bitset
- Sem cópia do states/ e sem `HashSet<string>` de 66M hashes hex
- Compacta uma vez no final e confere com o Libplanet (abre o DB e conta as chaves)
- Time: ~37 min
- Output: ~20-25 GB pruned states/

## 📁 Files

- **GcPipeline.cs** - Main orchestrator, coordinates all 3 phases
- **GcExporter.cs** - Phase 1: Export all KV pairs + índice hash→offset
- **GcIndex.cs** - Phase 2: índice hash→offset, bitset de vivos e BFS indexado
- **GcBfsFilter.cs** - BFS fixpoint antigo (multi-passe), mantido para comparação
- **GcWriter.cs** - Phase 3: Write only live nodes
- **GcResult.cs** - Data structures for results
- **INTEGRATION_GUIDE.md** - Step-by-step integration instructions
- **README.md** - This file

## 🚀 Quick Start

### 1. Copy Files

```bash
cd /home/vrunnx/teste/nc-snapshot
./copy_to_official_repo.sh /path/to/NineChronicles.Snapshot
```

### 2. Integrate

Follow instructions in `INTEGRATION_GUIDE.md` to:
- Modify `Program.cs` (line ~265)
- Replace `_stateStore.CopyStates()` with GC Pipeline

### 3. Build & Test

```bash
cd /path/to/NineChronicles.Snapshot
dotnet build -c Release
dotnet run -- --apv "..." --output-directory ./test --store-path /path/to/blockchain
```

### 4. Verify

- States size reduced to ~20-25 GB ✓
- Snapshot works when extracted ✓
- Node loads without errors ✓
- Logs show 3 phases with timings ✓

## 💡 Key Features

### 100% C# Implementation
- No Rust or external binaries required
- Single codebase, easy to maintain
- Integrated debugging

### Safe with Fallback
```csharp
if (!gcResult.Success)
{
    // Automatically falls back to CopyStates
    _logger.Warning("GC failed, using CopyStates fallback");
    _stateStore.CopyStates(stateHashes, newStateStore);
}
```

### Detailed Metrics
```
✅ GC Pipeline Complete!
   ⏱️  Total Time: 195.0 min
   📊 Breakdown: Phase1=43.2m, Phase2=114.7m, Phase3=37.1m
   💾 Nodes: 201,800,000 → 66,229,435 (67.2% removed)
```

### Format Compatible
- Preserves RocksDB format_version
- No corruption issues
- Node can load snapshot immediately

## 🧪 Testing

Comprehensive test coverage:
- Unit tests for each phase
- Integration test end-to-end
- Validation with real blockchain data
- Performance benchmarks

See `INTEGRATION_GUIDE.md` for testing checklist.

## 📊 Real-World Results

Based on testing with Nine Chronicles mainnet blockchain:

```
Original states/:     201,800,000 nodes (68 GB)
After GC:              66,229,435 nodes (20 GB)
Garbage removed:      135,570,565 nodes (67.2%)

Time breakdown:
  Phase 1 (Export):   43.2 min
  Phase 2 (BFS):     114.7 min (33 levels deep)
  Phase 3 (Write):    37.1 min
  Total:             195.0 min (~3.25 hours)

Speedup: 20 hours → 3.25 hours = 6.1x faster!
```

## 🔧 Configuration

### Memory Requirements
- **Phase 1**: ~2-3 GB
- **Phase 2**: ~15-20 GB (loads export into memory)
- **Phase 3**: ~2-3 GB

Total: **~20 GB RAM recommended**

### Disk Space Requirements
- Temp directory: ~200 GB during process
- Final output: ~20-25 GB

**Total: ~220 GB free space needed**

### Optimization Options

**Less Memory (slower)**:
- Use streaming BFS instead of loading all into memory
- Trade-off: 2-3x slower but uses only ~2-3 GB RAM

**Faster BFS (more CPU)**:
- Add parallel processing in GcIndex.cs
- Trade-off: Higher CPU usage

## 🐛 Troubleshooting

### Issue: Out of Memory
**Solution**: Ensure 20+ GB RAM available, or use streaming mode

### Issue: Disk full
**Solution**: Ensure 220+ GB free space, or use different temp directory

### Issue: GC fails
**Solution**: Check logs for error, automatic fallback to CopyStates

### Issue: Node can't load snapshot
**Solution**: Verify format compatibility (should not happen - we preserve format)

See `INTEGRATION_GUIDE.md` for more troubleshooting tips.

## 📝 License

Same as NineChronicles.Snapshot - check repository root for license.

## 🤝 Contributing

1. Test with your blockchain
2. Report issues or improvements
3. Submit PR with test results

## 📚 References

- Original Issue: Slow snapshot creation
- Related: State size reduction
- Benchmark data: See PR description

---

**Ready to integrate!** Follow `INTEGRATION_GUIDE.md` for step-by-step instructions.

Questions? Check the guide or open an issue.
