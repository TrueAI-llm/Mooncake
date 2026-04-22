# OBMM Transport Plugin for Mooncake Transfer Engine

**Date:** 2026-04-22
**Status:** Draft

## Summary

Add OBMM (Ownership-Based Memory Management) as a new transport backend in Mooncake's Transfer Engine. OBMM provides transparent load/store access to remote DRAM via the UB (Unified Bus) interconnect on Kunpeng hardware. The plugin uses OBMM's mmap-based share model with non-cacheable (`O_SYNC`) mappings.

Unlike other transports that copy data between local and remote buffers, OBMM's shared-memory model enables **zero-copy access**: once the remote memory is mmap'd, the virtual address can be used directly by the CPU or programmed into a device (GPU/NPU/accelerator) for direct DMA, eliminating memcpy entirely.

## Motivation

Mooncake's Transfer Engine supports multiple transport protocols (RDMA, TCP, NVLink, etc.) but lacks support for OBMM's shared-memory model. OBMM enables direct CPU load/store to remote DRAM without explicit data transfer APIs. Integrating OBMM as a transport allows Mooncake applications to use the UB interconnect through Mooncake's standard `submitTransfer()` interface, and also access remote memory directly for zero-copy scenarios.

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

    // Called by MultiTransport for grouped transfer requests
    Status submitTransferTask(
        const std::vector<TransferTask*>& task_list) override;

    Status getTransferStatus(BatchID batch_id, size_t task_id,
                             TransferStatus& status) override;

    // Zero-copy API: get the mmap'd virtual address for a remote segment.
    // The returned pointer can be used directly by the CPU or programmed
    // into a device for direct DMA access (no memcpy needed).
    void* getRemoteAddr(SegmentID target_id, uint64_t offset = 0);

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

    // Exported segments keyed by local_ptr address for thread-safe lookup
    std::mutex export_mutex_;
    std::unordered_map<void*, ExportedSegment> exported_segments_;

    std::mutex import_mutex_;
    std::unordered_map<SegmentID, ImportedMapping> imported_mappings_;

    // Worker threads for memcpy-based submitTransferTask path
    std::atomic<bool> running_{false};
    std::vector<std::thread> workers_;
    std::mutex queue_mutex_;
    std::condition_variable queue_cv_;
    std::queue<Slice*> work_queue_;

    void workerLoop();
    std::string encodeMemDesc(const struct obmm_mem_desc& desc);
    struct obmm_mem_desc decodeMemDesc(const std::string& encoded);
    Status ensureImported(SegmentID target_id);
};
```

### Key Design Decisions

1. **Non-cacheable mappings (`O_SYNC`)**: Avoids the need for `obmm_set_ownership()` calls. Simpler implementation. The mmap'd VA is directly accessible by both CPU and devices without cache coherency concerns.

2. **OBMM allocates memory**: `obmm_export()` is called with size per-NUMA node (not address). OBMM's kernel module allocates the memory. The exporter then mmaps its own shmdev to obtain a local pointer. **Note**: `registerLocalMemory()` must be called with `addr = nullptr`; the transport ignores the `addr` parameter and uses the mmap'd address from OBMM instead.

3. **Zero-copy by default**: The mmap'd virtual address is the key output of OBMM. Once mapped, both CPU (via load/store) and devices (via DMA to the VA) can access remote memory directly without any memcpy. The `getRemoteAddr()` API exposes this capability.

4. **Memcpy fallback for compatibility**: `submitTransferTask()` still performs memcpy to remain compatible with Mooncake's existing `TransferRequest` API (which assumes a local source buffer). Applications that want zero-copy should use `getRemoteAddr()` directly instead of `submitTransfer()`.

5. **Lazy import**: Remote segments are imported on first access via `ensureImported()`, not at transport initialization.

6. **`submitTransferTask()` not `submitTransfer()`**: MultiTransport calls `submitTransferTask()` on individual transports, not `submitTransfer()`. The override is required for transfers to work through the normal code path.

### Slice Union Extension

The `Slice` union in `transport.h` needs a new field:

```cpp
// In transport.h, Slice::union, add:
struct {
    void *dest_addr;    // mmap'd remote address (mapped_addr + target_offset + slice_offset)
} obmm;
```

This is a minimal change to the shared header -- adds one field to the union without affecting other transports.

## Data Flow

### Target Side (Exporter) -- Registration

```
registerLocalMemory(nullptr, length, "cpu:0", ...)
  1. Parse location to determine target NUMA node index
  2. Zero-initialize a per-NUMA size array:
       size_t numa_lengths[OBMM_MAX_LOCAL_NUMA_NODES] = {0};
       numa_lengths[numa_node] = length;
     OBMM_MAX_LOCAL_NUMA_NODES is defined in libobmm.h as 16.
  3. obmm_export(numa_lengths, OBMM_EXPORT_FLAG_ALLOW_MMAP, &desc)
     -> OBMM kernel allocates memory, returns mem_id + mem_desc (UBA, tokenid, EIDs)
  4. fd = open("/dev/obmm_shmdev{mem_id}", O_RDWR | O_SYNC)
  5. local_ptr = mmap(NULL, length, PROT_READ|PROT_WRITE, MAP_SHARED, fd, 0)
  6. Create BufferDesc: addr=local_ptr, length=length, tseg=[encodeMemDesc(desc)]
  7. metadata_->addLocalMemoryBuffer(buffer_desc)
  8. exported_segments_[local_ptr] = {local_ptr, length, mem_id, fd, desc}
     (stored under export_mutex_ for thread safety)
```

### Initiator Side (Importer) -- First Access

```
ensureImported(target_id) [called under import_mutex_]
  1. Check imported_mappings_ for existing mapping -> return if found
  2. Fetch SegmentDesc from metadata via meta()->getSegmentDescByID(target_id)
  3. Decode obmm_mem_desc from BufferDesc.tseg[0]
  4. obmm_import(&desc, OBMM_IMPORT_FLAG_ALLOW_MMAP, 0, nullptr)
     -> Returns mem_id, creates /dev/obmm_shmdev{mem_id}
  5. fd = open("/dev/obmm_shmdev{mem_id}", O_RDWR | O_SYNC)
  6. mapped = mmap(NULL, length, PROT_READ|PROT_WRITE, MAP_SHARED, fd, 0)
  7. Cache imported_mappings_[target_id] = {fd, mapped, length, mem_id}
```

### Zero-Copy Path (Primary)

After `ensureImported()`, the initiator can access remote memory directly:

```cpp
// Get the remote virtual address -- no memcpy needed
void* remote_ptr = transport->getRemoteAddr(target_segment_id, target_offset);

// CPU direct access:
*(uint64_t*)remote_ptr = value;          // WRITE: direct store
value = *(uint64_t*)remote_ptr;          // READ: direct load

// Device DMA: program the VA into the device's address space
device_program_dma(engine, remote_ptr, length);
```

This is the key advantage of OBMM: the mmap'd VA is a real address backed by remote DRAM. No data movement API is needed -- the hardware handles routing load/store instructions across the UB interconnect transparently.

### Memcpy Path (Compatibility -- submitTransferTask)

For compatibility with Mooncake's `TransferRequest` API:

```
submitTransferTask(task_list)
  For each task in task_list:
    1. ensureImported(task->request->target_id)
    2. Get ImportedMapping for target_id
    3. Slice the request into blocks (existing kBlockSize pattern)
    4. For each slice:
       - slice->obmm.dest_addr = mapped_addr + request.target_offset + slice_offset
       - slice->dest_rkeys is left empty (OBMM does not use RDMA-style keys)
       - slice->peer_nic_path is left empty
       - Enqueue slice to work_queue_ under queue_mutex_
       - Signal queue_cv_ to wake a worker
```

### Worker Thread Pool

Started during `install()`, stopped in destructor:

```
install():
  1. Store metadata_ and local_server_name_
  2. allocateLocalSegmentID() with protocol = "obmm"
  3. startHandshakeDaemon()
  4. metadata_->updateLocalSegmentDesc()
  5. Start N worker threads (N = std::thread::hardware_concurrency()):
       running_ = true
       for i in 0..N: workers_.emplace_back(&ObmmTransport::workerLoop, this)

workerLoop():
  while (running_) {
    1. Wait on queue_cv_ for slice in work_queue_
    2. Dequeue slice under queue_mutex_
    3. If WRITE: memcpy(slice->obmm.dest_addr, slice->source_addr, slice->length)
       If READ:  memcpy(slice->source_addr, slice->obmm.dest_addr, slice->length)
    4. On success: slice->markSuccess()
       On failure: slice->markFailed()
  }
```

### getTransferStatus

```
getTransferStatus(batch_id, task_id, status):
  1. auto& task = toBatchDesc(batch_id).task_list[task_id]
  2. If task.is_finished:
       status.s = (task.failed_slice_count > 0) ? FAILED : COMPLETED
       status.transferred_bytes = task.transferred_bytes
  3. Else:
       status.s = WAITING (or PENDING if some slices posted)
```

### Cleanup

```
unregisterLocalMemory(addr):
  1. Under export_mutex_: find ExportedSegment where local_ptr == addr
  2. munmap(local_ptr, length)
  3. close(fd)
  4. obmm_unexport(mem_id, 0)
  5. metadata_->removeLocalMemoryBuffer(addr)
  6. Erase from exported_segments_

~ObmmTransport():
  1. Stop worker threads:
     running_ = false
     queue_cv_.notify_all()
     for each worker: worker.join()
  2. For each ImportedMapping:
     munmap(mapped_addr, mapped_length)
     close(fd)
     obmm_unimport(mem_id, 0)
  3. For each ExportedSegment:
     munmap(local_ptr, length)
     close(fd)
     obmm_unexport(mem_id, 0)
```

Worker threads are stopped first (step 1) to ensure no in-flight slices are accessing mmap'd memory during cleanup (steps 2-3).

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

Both `encodeMemDesc()` and `decodeMemDesc()` handle this serialization. The 128-bit EID fields are encoded as colon-separated hex byte pairs.

## Benchmark

The existing `transfer_engine_bench.cpp` is used with `--protocol obmm`. No benchmark code changes are required -- the benchmark calls `installTransport("obmm", args)` which routes to `ObmmTransport` via the factory.

The benchmark exercises the memcpy path via `submitTransfer()`. For zero-copy benchmarking, a separate microbenchmark that calls `getRemoteAddr()` and performs direct load/store can be added later.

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
5. **`mooncake-transfer-engine/include/transport/transport.h`**: Add `obmm` field to `Slice` union (see Slice Union Extension section above)

Dependencies:
- `libobmm.so` from the OBMM userspace library
- `/usr/include/ub/obmm.h` kernel UAPI header (compile-time)

## Error Handling

- `obmm_export()` failure: Return error from `registerLocalMemory()`, log the ioctl errno.
- `obmm_import()` failure: Return error from `ensureImported()`, propagate to `submitTransferTask()`.
- `mmap()` failure: Return error, fall back is not applicable (no alternative path).
- `memcpy()` failure: Caught via signal handler or explicit check; call `markFailed()` on the slice.

## Limitations

- **Hardware-dependent**: Requires Kunpeng hardware with UB interconnect, UMMU, and the OBMM kernel module loaded.
- **Non-cacheable performance**: Using `O_SYNC` means no CPU caching. For workloads with high temporal locality, a cacheable mapping with ownership management would be faster but more complex.
- **Segment size alignment**: OBMM requires 2 MB alignment for exported regions (`OBMM_BASIC_GRANU`).
- **Zero-copy requires application awareness**: The memcpy path (`submitTransferTask`) still copies data. To fully benefit from OBMM's zero-copy capability, the application must use `getRemoteAddr()` to obtain the remote VA and access it directly or program it into a device.
