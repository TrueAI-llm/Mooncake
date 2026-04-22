#ifndef OBMMSHARE_TRANSPORT_H_
#define OBMMSHARE_TRANSPORT_H_

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "transport/transport.h"

// OBMM headers
#include <ub/obmm.h>
extern "C" {
#include <libobmm.h>
}

namespace mooncake {

class ObmmTransport : public Transport {
public:
    ObmmTransport();
    ~ObmmTransport() override;

    Status submitTransfer(BatchID batch_id,
                          const std::vector<TransferRequest>& entries) override;

    Status submitTransferTask(
        const std::vector<TransferTask*>& task_list) override;

    Status getTransferStatus(BatchID batch_id, size_t task_id,
                             TransferStatus& status) override;

    void* getRemoteAddr(SegmentID target_id, uint64_t offset = 0);

protected:
    int install(std::string& local_server_name,
                std::shared_ptr<TransferMetadata> meta,
                std::shared_ptr<Topology> topo) override;

    int registerLocalMemory(void* addr, size_t length,
                            const std::string& location,
                            bool remote_accessible,
                            bool update_metadata = true) override;

    int unregisterLocalMemory(void* addr,
                              bool update_metadata = true) override;

    int registerLocalMemoryBatch(
        const std::vector<BufferEntry>& buffer_list,
        const std::string& location) override;

    int unregisterLocalMemoryBatch(
        const std::vector<void*>& addr_list) override;

    const char* getName() const override { return "obmm"; }

private:
    struct ExportedSegment {
        void* local_ptr;
        size_t length;
        uint64_t mem_id;
        int fd;
        struct obmm_mem_desc desc;
    };

    struct ImportedMapping {
        int fd;
        void* mapped_addr;
        size_t mapped_length;
        uint64_t mem_id;
        uint64_t original_addr;
    };

    std::mutex export_mutex_;
    std::unordered_map<void*, ExportedSegment> exported_segments_;

    std::mutex import_mutex_;
    std::unordered_map<SegmentID, std::vector<ImportedMapping>> imported_segments_;

    std::atomic<bool> running_{false};
    std::vector<std::thread> workers_;
    std::mutex queue_mutex_;
    std::condition_variable queue_cv_;
    std::queue<Slice*> work_queue_;

    void workerLoop();
    std::string encodeMemDesc(const struct obmm_mem_desc& desc);
    struct obmm_mem_desc decodeMemDesc(const std::string& encoded);
    Status ensureImported(SegmentID target_id);
    void stopWorkers();
    int allocateLocalSegmentID(std::shared_ptr<Topology> topo);
    int startHandshakeDaemon(std::string& local_server_name);
};

}  // namespace mooncake

#endif  // OBMMSHARE_TRANSPORT_H_
