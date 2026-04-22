# OBMM Transport Plugin for Mooncake Transfer Engine

**Date:** 2026-04-22
**Status:** Draft

## Summary

Add OBMM (Ownership-Based Memory Management) as a new transport backend in Mooncake's Transfer Engine. OBMM provides transparent load/store access to remote DRAM via the UB (Unified Bus) interconnect on Kunpeng hardware. The plugin uses OBMM's mmap-based share model with non-cacheable (`O_SYNC`) mappings, performing data transfer via `memcpy()` to/from mmap'd remote memory.

## Motivation

Mooncake's Transfer Engine supports multiple transport protocols (RDMA, TCP, NVLink, etc.) but lacks support for OBMM's shared-memory model. OBMM enables direct CPU load/store to remote DRAM without explicit data transfer APIs. Integrating OBMM as a transport allows Mooncake applications to use the UB interconnect through Mooncake's standard `submitTransfer()` interface.

A standalone benchmark (no inference service dependency) is achieved by extending the existing `transfer_engine_bench.cpp` with `--protocol obmm`.

## Architecture

### Component Location

```
mooncake-transfer-engine/
├── include/transport/obmm_transport/
│   └── obmm_transport.h
└── src/transport/obmm_transport/
    └── obmm_transport.cpp
```

### Class Design

`ObmmTransport` inherits from `Transport` and implements all required virtual methods:

```cpp
class ObmmTransport : public Transport {
public:
    ObmmTransport();
    ~ObmmTransport() override;

    Status submitTransfer(BatchID batch_id,
                          const std::vector<TransferRequest>& entries) override;
    Status getTransferStatus(BatchID batch_id, size_t task_id,
                             TransferStatus& status) override;

protected:
    int install(std::string& local_server_name,
                std::shared_ptr<TransferMetadata> meta,
                std::shared_ptr<Topology> topo) override;
    int registerLocalMemory(void* addr, size_t length,
                            const std::string& location,
                            bool remote_accessible, bool update_metadata) override;
    int unregisterLocalMemory(void* addr, bool update_metadata) override;
    int registerLocalMemoryBatch(const std::vector<BufferEntry>& buffer_list,
                                 const std::string& location) override;
    int unregisterLocalMemoryBatch(const std::vector<void*>& addr_list) override;
    const char* getName() const override { return "obmm"; }

private:
    struct ExportedSegment {
        void* local_ptr;        // mmap result on exporter's own shmdev
        size_t length;
        uint64_t mem_id;
        int fd;                 // shmdev fd
        struct obmm_mem_desc desc;
    };

    struct ImportedMapping {
        int fd;
        void* mapped_addr;
        size_t mapped_length;
        uint64_t mem_id;
    };

    std::vector<ExportedSegment> exported_segments_;
    std::unordered_map<SegmentID, ImportedMapping> imported_mappings_;
    std::mutex import_mutex_;

    std::string encodeMemDesc(const struct obmm_mem_desc& desc);
    struct obmm_mem_desc decodeMemDesc(const std::string& encoded);
    Status ensureImported(SegmentID target_id);
};
```

### Key Design Decisions

1. **Non-cacheable mappings (`O_SYNC`)**: Avoids the need for `obmm_set_ownership()` calls. Simpler implementation at the cost of higher per-access latency (no CPU cache). This is acceptable for bulk transfer workloads where throughput matters more than per-access latency.

2. **OBMM allocates memory**: `obmm_export()` is called with size (per-NUMA), not address. OBMM's kernel module allocates the memory. The exporter then mmaps its own shmdev to obtain a local pointer, which is registered as the buffer address in Mooncake's metadata.

3. **Lazy import**: Remote segments are imported on first access via `ensureImported()`, not at transport initialization. This avoids importing segments that are never used.

4. **Synchronous memcpy in worker threads**: Similar to TCP transport, slices are processed by worker threads that call `memcpy()` and then `markSuccess()`/`markFailed()`. No hardware completion queue.

## Data Flow

### Target Side (Exporter) -- Registration

```
registerLocalMemory(nullptr, length, "cpu:0", ...)
  1. Parse location to determine target NUMA node
  2. obmm_export({[numa_node] = length}, OBMM_EXPORT_FLAG_ALLOW_MMAP, &desc)
     -> OBMM allocates memory, returns mem_id + mem_desc (UBA, tokenid, EIDs)
  3. fd = open("/dev/obmm_shmdev{mem_id}", O_RDWR | O_SYNC)
  4. local_ptr = mmap(NULL, length, PROT_READ|PROT_WRITE, MAP_SHARED, fd, 0)
  5. Create BufferDesc: addr=local_ptr, length=length, tseg=[encodeMemDesc(desc)]
  6. metadata_->addLocalMemoryBuffer(buffer_desc)
  7. Store ExportedSegment {local_ptr, length, mem_id, fd, desc}
```

### Initiator Side (Importer) -- First Access

```
ensureImported(target_id)
  1. Check imported_mappings_ for existing mapping
  2. Fetch SegmentDesc from metadata
  3. Decode obmm_mem_desc from BufferDesc.tseg[0]
  4. obmm_import(&desc, OBMM_IMPORT_FLAG_ALLOW_MMAP, 0, nullptr)
     -> Returns mem_id, creates /dev/obmm_shmdev{mem_id}
  5. fd = open("/dev/obmm_shmdev{mem_id}", O_RDWR | O_SYNC)
  6. mapped = mmap(NULL, length, PROT_READ|PROT_WRITE, MAP_SHARED, fd, 0)
  7. Cache imported_mappings_[target_id] = {fd, mapped, length, mem_id}
```

### Initiator Side -- Submit Transfer

```
submitTransfer(batch_id, entries)
  For each entry:
    1. ensureImported(entry.target_id)
    2. Slice entry into blocks (existing kBlockSize pattern)
    3. For each slice:
       - dest_addr = imported_mappings_[target_id].mapped_addr + entry.target_offset + slice_offset
       - Submit to worker thread
```

### Worker Thread

```
workerLoop():
  1. Dequeue slice
  2. If WRITE: memcpy(dest_addr, source, length)
  3. If READ:  memcpy(source, dest_addr, length)
  4. markSuccess() or markFailed()
```

### Cleanup

```
unregisterLocalMemory(addr):
  1. Find ExportedSegment where local_ptr == addr
  2. munmap(local_ptr, length)
  3. close(fd)
  4. obmm_unexport(mem_id, 0)
  5. metadata_->removeLocalMemoryBuffer(addr)

~ObmmTransport():
  For each ImportedMapping:
    munmap(mapped_addr, mapped_length)
    close(fd)
    obmm_unimport(mem_id, 0)
  For each ExportedSegment:
    munmap(local_ptr, length)
    close(fd)
    obmm_unexport(mem_id, 0)
```

## Metadata Exchange

The `obmm_mem_desc` structure is serialized as JSON and stored in `BufferDesc::tseg[0]`, reusing the existing transport-segment field that UB transport uses.

JSON format:
```json
{
  "addr": "0x12345678",
  "length": 1073741824,
  "tokenid": 42,
  "seid": "01:02:03:04:05:06:07:08:09:0a:0b:0c:0d:0e:0f:10",
  "deid": "11:12:13:14:15:16:17:18:19:1a:1b:1c:1d:1e:1f:20",
  "scna": 100,
  "dcna": 200
}
```

Both `encodeMemDesc()` and `decodeMemDesc()` handle this serialization.

## Benchmark

The existing `transfer_engine_bench.cpp` is used with `--protocol obmm`. No benchmark code changes are required -- the benchmark calls `installTransport("obmm", args)` which routes to `ObmmTransport` via the factory.

Usage:
```bash
# Target (exporter)
./transfer_engine_bench --mode target --protocol obmm \
    --metadata etcd://127.0.0.1:2379 --local_server_name target \
    --buffer_size 1G

# Initiator (importer)
./transfer_engine_bench --mode initiator --protocol obmm \
    --metadata etcd://127.0.0.1:2379 --local_server_name initiator \
    --target_name target --operation write \
    --block_size 1M --batch_size 8 --threads 4 --duration 30
```

## Build System Changes

1. **`mooncake-common/common.cmake`**: Add `option(USE_OBMM "Enable OBMM transport" OFF)`
2. **`mooncake-transfer-engine/src/transport/CMakeLists.txt`**: Add conditional `add_subdirectory(obmm_transport)`
3. **`mooncake-transfer-engine/src/multi_transport.cpp`**: Add `#ifdef USE_OBMM` branch in `installTransport()` factory: `if (proto == "obmm") return new ObmmTransport();`
4. **`mooncake-transfer-engine/CMakeLists.txt`**: Link `libobmm` when `USE_OBMM` is enabled

Dependencies:
- `libobmm.so` from the OBMM userspace library
- `/usr/include/ub/obmm.h` kernel UAPI header (compile-time)

## Error Handling

- `obmm_export()` failure: Return error from `registerLocalMemory()`, log the ioctl errno.
- `obmm_import()` failure: Return error from `ensureImported()`, propagate to `submitTransfer()`.
- `mmap()` failure: Return error, fall back is not applicable (no alternative path).
- `memcpy()` failure: Caught via signal handler or explicit check; call `markFailed()` on the slice.

## Limitations

- **Hardware-dependent**: Requires Kunpeng hardware with UB interconnect, UMMU, and the OBMM kernel module loaded.
- **Non-cacheable performance**: Using `O_SYNC` means no CPU caching. For workloads with high temporal locality, a cacheable mapping with ownership management would be faster but more complex.
- **No zero-copy**: Data is copied via `memcpy()` between the user's source buffer and the mmap'd region. This is the same model as TCP transport.
- **Segment size alignment**: OBMM requires 2 MB alignment for exported regions (`OBMM_BASIC_GRANU`).
