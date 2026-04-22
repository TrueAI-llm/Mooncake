#include "transport/obmm_transport/obmm_transport.h"

#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>

#include <cassert>
#include <cstring>
#include <inttypes.h>
#include <json/json.h>
#include <sstream>

#include "transfer_metadata.h"

namespace mooncake {

ObmmTransport::ObmmTransport() = default;

ObmmTransport::~ObmmTransport() {
    stopWorkers();

    for (auto& [sid, mappings] : imported_segments_) {
        for (auto& mapping : mappings) {
            if (mapping.mapped_addr && mapping.mapped_addr != MAP_FAILED)
                munmap(mapping.mapped_addr, mapping.mapped_length);
            if (mapping.fd >= 0) close(mapping.fd);
            if (mapping.mem_id != OBMM_INVALID_MEMID)
                obmm_unimport(mapping.mem_id, 0);
        }
    }
    imported_segments_.clear();

    for (auto& [addr, seg] : exported_segments_) {
        if (seg.mem_id != OBMM_INVALID_MEMID)
            obmm_unexport(seg.mem_id, 0);
    }
    exported_segments_.clear();
}

void ObmmTransport::stopWorkers() {
    running_.store(false);
    queue_cv_.notify_all();
    for (auto& w : workers_) {
        if (w.joinable()) w.join();
    }
    workers_.clear();
}

int ObmmTransport::install(std::string& local_server_name,
                            std::shared_ptr<TransferMetadata> meta,
                            std::shared_ptr<Topology> topo) {
    int rc = Transport::install(local_server_name, meta, topo);
    if (rc) return rc;

    rc = allocateLocalSegmentID(topo);
    if (rc) return rc;

    rc = startHandshakeDaemon(local_server_name_);
    if (rc) return rc;

    meta->updateLocalSegmentDesc();

    running_.store(true);
    unsigned int num_workers = std::thread::hardware_concurrency();
    if (num_workers == 0) num_workers = 4;
    for (unsigned int i = 0; i < num_workers; i++) {
        workers_.emplace_back(&ObmmTransport::workerLoop, this);
    }

    return 0;
}

int ObmmTransport::allocateLocalSegmentID(std::shared_ptr<Topology> topo) {
    auto desc = metadata_->getSegmentDesc(local_server_name_);
    if (!desc) desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = local_server_name_;
#ifdef ENABLE_MULTI_PROTOCOL
    if (!desc->protocol.empty()) desc->protocol += ",";
    desc->protocol += "obmm";
#else
    desc->protocol = "obmm";
#endif
    if (topo) {
        desc->topology = *(topo.get());
    }
    metadata_->addLocalSegment(LOCAL_SEGMENT_ID, local_server_name_, std::move(desc));
    return 0;
}

int ObmmTransport::startHandshakeDaemon(std::string& local_server_name) {
    return metadata_->startHandshakeDaemon(
        [](const TransferMetadata::HandShakeDesc& peer_desc,
           TransferMetadata::HandShakeDesc& local_desc) {
            // OBMM doesn't need to process daemon handshake in a specific way yet
            return 0;
        },
        metadata_->localRpcMeta().rpc_port, metadata_->localRpcMeta().sockfd);
}

void ObmmTransport::workerLoop() {
    while (running_.load()) {
        Slice* slice = nullptr;
        {
            std::unique_lock<std::mutex> lock(queue_mutex_);
            queue_cv_.wait_for(lock, std::chrono::milliseconds(100),
                               [this] { return !work_queue_.empty() || !running_.load(); });
            if (!running_.load() && work_queue_.empty()) return;
            if (work_queue_.empty()) continue;
            slice = work_queue_.front();
            work_queue_.pop();
        }

        if (!slice) continue;

        // OBMM memcpy to non-cacheable mmap'd remote memory.
        // Hardware link errors manifest as SIGSEGV/SIGBUS and cannot be
        // caught here — the process will terminate. This is an inherent
        // limitation of shared-memory transports vs. network-based ones.
        if (slice->opcode == TransferRequest::WRITE) {
            memcpy(slice->obmm.dest_addr, slice->source_addr, slice->length);
        } else {
            memcpy(slice->source_addr, slice->obmm.dest_addr, slice->length);
        }
        slice->markSuccess();
    }
}

std::string ObmmTransport::encodeMemDesc(const struct obmm_mem_desc& desc) {
    Json::Value root;
    char addr_buf[32];
    snprintf(addr_buf, sizeof(addr_buf), "0x%" PRIx64, desc.addr);
    root["addr"] = addr_buf;
    root["length"] = static_cast<Json::UInt64>(desc.length);
    root["tokenid"] = desc.tokenid;
    root["scna"] = desc.scna;
    root["dcna"] = desc.dcna;

    std::string seid_str, deid_str;
    for (int i = 0; i < 16; i++) {
        if (i > 0) { seid_str += ":"; deid_str += ":"; }
        char tmp[4];
        snprintf(tmp, sizeof(tmp), "%02x", desc.seid[i]);
        seid_str += tmp;
        snprintf(tmp, sizeof(tmp), "%02x", desc.deid[i]);
        deid_str += tmp;
    }
    root["seid"] = seid_str;
    root["deid"] = deid_str;

    Json::StreamWriterBuilder builder;
    builder["indentation"] = "";
    return Json::writeString(builder, root);
}

struct obmm_mem_desc ObmmTransport::decodeMemDesc(const std::string& encoded) {
    struct obmm_mem_desc desc = {};
    Json::Value root;
    Json::CharReaderBuilder builder;
    std::istringstream stream(encoded);
    std::string errors;
    Json::parseFromStream(builder, stream, &root, &errors);

    std::string addr_str = root["addr"].asString();
    desc.addr = std::stoull(addr_str, nullptr, 16);
    desc.length = root["length"].asUInt64();
    desc.tokenid = root["tokenid"].asUInt();
    desc.scna = root["scna"].asUInt();
    desc.dcna = root["dcna"].asUInt();

    auto parse_eid = [](const std::string& s, uint8_t* out) {
        size_t pos = 0, idx = 0;
        while (pos < s.size() && idx < 16) {
            out[idx++] = std::stoul(s.substr(pos, 2), nullptr, 16);
            pos += 2;
            if (pos < s.size() && s[pos] == ':') pos++;
        }
    };
    parse_eid(root["seid"].asString(), desc.seid);
    parse_eid(root["deid"].asString(), desc.deid);
    desc.priv_len = 0;

    return desc;
}

int ObmmTransport::registerLocalMemory(void* addr, size_t length,
                                        const std::string& location,
                                        bool remote_accessible,
                                        bool update_metadata) {
    if (!addr) {
        LOG(ERROR) << "addr cannot be nullptr for obmm_export_useraddr";
        return -1;
    }

    struct obmm_mem_desc desc = {};
    mem_id mid = obmm_export_useraddr(0, addr, length, 0, &desc);
    if (mid == OBMM_INVALID_MEMID) {
        LOG(ERROR) << "obmm_export_useraddr failed, errno=" << errno;
        return -1;
    }

    // obmm_mem_desc has a flexible array member priv[].
    // We never use vendor-private data (priv_len must be 0).
    assert(desc.priv_len == 0);

    BufferDesc buffer_desc;
    buffer_desc.name = local_server_name_;
    buffer_desc.addr = reinterpret_cast<uint64_t>(addr);
    buffer_desc.length = length;
    buffer_desc.tseg.push_back(encodeMemDesc(desc));

    int rc = meta()->addLocalMemoryBuffer(buffer_desc, update_metadata);
    if (rc) {
        obmm_unexport(mid, 0);
        return rc;
    }

    {
        std::lock_guard<std::mutex> lock(export_mutex_);
        ExportedSegment seg;
        seg.local_ptr = addr;
        seg.length = length;
        seg.mem_id = mid;
        seg.fd = -1;
        seg.desc = desc;
        exported_segments_[addr] = std::move(seg);
    }

    return 0;
}

int ObmmTransport::unregisterLocalMemory(void* addr, bool update_metadata) {
    ExportedSegment seg;
    {
        std::lock_guard<std::mutex> lock(export_mutex_);
        auto it = exported_segments_.find(addr);
        if (it == exported_segments_.end()) {
            LOG(ERROR) << "unregisterLocalMemory: address not found";
            return -1;
        }
        seg = std::move(it->second);
        exported_segments_.erase(it);
    }

    obmm_unexport(seg.mem_id, 0);
    return meta()->removeLocalMemoryBuffer(addr, update_metadata);
}

int ObmmTransport::registerLocalMemoryBatch(
    const std::vector<BufferEntry>& buffer_list,
    const std::string& location) {
    for (auto& entry : buffer_list) {
        int rc = registerLocalMemory(entry.addr, entry.length, location,
                                     true, false);
        if (rc) return rc;
    }
    return meta()->updateLocalSegmentDesc();
}

int ObmmTransport::unregisterLocalMemoryBatch(
    const std::vector<void*>& addr_list) {
    for (auto* addr : addr_list) {
        int rc = unregisterLocalMemory(addr, false);
        if (rc) return rc;
    }
    return meta()->updateLocalSegmentDesc();
}

Status ObmmTransport::ensureImported(SegmentID target_id) {
    {
        std::lock_guard<std::mutex> lock(import_mutex_);
        if (imported_segments_.count(target_id)) return Status::OK();
    }

    auto& meta_ref = meta();
    auto segment_desc = meta_ref->getSegmentDescByID(target_id);
    if (!segment_desc) return Status::InvalidArgument("segment not found");

    if (segment_desc->buffers.empty())
        return Status::InvalidArgument("no buffers in segment");

    std::vector<ImportedMapping> new_mappings;

    for (const auto& buffer_desc : segment_desc->buffers) {
        if (buffer_desc.tseg.empty()) continue;

        struct obmm_mem_desc desc = decodeMemDesc(buffer_desc.tseg[0]);

        mem_id mid = obmm_import(&desc, OBMM_IMPORT_FLAG_ALLOW_MMAP, 0, nullptr);
        if (mid == OBMM_INVALID_MEMID) {
            LOG(ERROR) << "obmm_import failed, errno=" << errno;
            for (auto& m : new_mappings) {
                munmap(m.mapped_addr, m.mapped_length);
                close(m.fd);
                obmm_unimport(m.mem_id, 0);
            }
            return Status::Memory("obmm_import failed");
        }

        char shmdev_path[64];
        snprintf(shmdev_path, sizeof(shmdev_path), "/dev/obmm_shmdev%" PRIu64, mid);
        int fd = open(shmdev_path, O_RDWR | O_SYNC);
        if (fd < 0) {
            LOG(ERROR) << "open importer shmdev failed: " << shmdev_path;
            obmm_unimport(mid, 0);
            for (auto& m : new_mappings) {
                munmap(m.mapped_addr, m.mapped_length);
                close(m.fd);
                obmm_unimport(m.mem_id, 0);
            }
            return Status::Memory("open shmdev failed");
        }

        void* mapped = mmap(nullptr, desc.length, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (mapped == MAP_FAILED) {
            LOG(ERROR) << "mmap importer shmdev failed, length=" << desc.length;
            close(fd);
            obmm_unimport(mid, 0);
            for (auto& m : new_mappings) {
                munmap(m.mapped_addr, m.mapped_length);
                close(m.fd);
                obmm_unimport(m.mem_id, 0);
            }
            return Status::Memory("mmap failed");
        }

        ImportedMapping mapping;
        mapping.fd = fd;
        mapping.mapped_addr = mapped;
        mapping.mapped_length = desc.length;
        mapping.mem_id = mid;
        mapping.original_addr = buffer_desc.addr;
        new_mappings.push_back(mapping);
    }

    {
        std::lock_guard<std::mutex> lock(import_mutex_);
        if (imported_segments_.count(target_id)) {
            // Already imported by another thread
            for (auto& m : new_mappings) {
                munmap(m.mapped_addr, m.mapped_length);
                close(m.fd);
                obmm_unimport(m.mem_id, 0);
            }
            return Status::OK();
        }
        imported_segments_[target_id] = std::move(new_mappings);
    }

    return Status::OK();
}

void* ObmmTransport::getRemoteAddr(SegmentID target_id, uint64_t offset) {
    Status s = ensureImported(target_id);
    if (!s.ok()) return nullptr;

    std::lock_guard<std::mutex> lock(import_mutex_);
    auto it = imported_segments_.find(target_id);
    if (it == imported_segments_.end()) return nullptr;
    
    for (auto& mapping : it->second) {
        if (offset >= mapping.original_addr && offset < mapping.original_addr + mapping.mapped_length) {
            uint64_t relative_offset = offset - mapping.original_addr;
            return static_cast<char*>(mapping.mapped_addr) + relative_offset;
        }
    }
    return nullptr;
}

Status ObmmTransport::submitTransfer(
    BatchID batch_id, const std::vector<TransferRequest>& entries) {
    auto& batch_desc = toBatchDesc(batch_id);
    if (batch_desc.batch_size < entries.size())
        return Status::InvalidArgument("batch too small");

    auto& task_list = batch_desc.task_list;
    size_t task_offset = task_list.size();
    task_list.resize(task_offset + entries.size());

    std::vector<TransferTask*> tasks;
    for (size_t i = 0; i < entries.size(); i++) {
        auto& task = task_list[task_offset + i];
        task.total_bytes = entries[i].length;
        task.batch_id = batch_id;
#ifdef USE_ASCEND_HETEROGENEOUS
        task.request = const_cast<TransferRequest*>(&entries[i]);
#else
        task.request = &entries[i];
#endif
        tasks.push_back(&task);
    }

    return submitTransferTask(tasks);
}

Status ObmmTransport::submitTransferTask(
    const std::vector<TransferTask*>& task_list) {
    static const size_t kBlockSize = 64 * 1024;

    for (auto* task : task_list) {
        auto& request = *task->request;
        Status s = ensureImported(request.target_id);
        if (!s.ok()) return s;

        void* mapped_addr = nullptr;
        uint64_t original_addr = 0;
        {
            std::lock_guard<std::mutex> lock(import_mutex_);
            auto it = imported_segments_.find(request.target_id);
            if (it == imported_segments_.end())
                return Status::InvalidArgument("mapping not found after import");
            
            for (auto& mapping : it->second) {
                if (request.target_offset >= mapping.original_addr && 
                    request.target_offset + request.length <= mapping.original_addr + mapping.mapped_length) {
                    mapped_addr = mapping.mapped_addr;
                    original_addr = mapping.original_addr;
                    break;
                }
            }
        }

        if (!mapped_addr) {
            LOG(ERROR) << "Target offset out of bounds for ObmmTransport";
            task->failed_slice_count += (request.length / kBlockSize) + 1;
            continue;
        }

        size_t remaining = request.length;
        size_t offset = 0;
        while (remaining > 0) {
            size_t slice_len = std::min(remaining, kBlockSize);

            Slice* slice = getSliceCache().allocate();
            slice->source_addr = static_cast<char*>(request.source) + offset;
            slice->length = slice_len;
            slice->opcode = request.opcode;
            slice->target_id = request.target_id;
            slice->status = Slice::PENDING;
            slice->task = task;
            slice->dest_rkeys.clear();
            slice->peer_nic_path.clear();

            slice->obmm.dest_addr = static_cast<char*>(mapped_addr) +
                                    (request.target_offset - original_addr) + offset;

            task->slice_list.push_back(slice);
            __sync_fetch_and_add(&task->slice_count, 1);

            {
                std::lock_guard<std::mutex> lock(queue_mutex_);
                work_queue_.push(slice);
            }
            queue_cv_.notify_one();

            offset += slice_len;
            remaining -= slice_len;
        }
    }
    return Status::OK();
}

Status ObmmTransport::getTransferStatus(BatchID batch_id, size_t task_id,
                                          TransferStatus& status) {
    auto& batch_desc = toBatchDesc(batch_id);
    if (task_id >= batch_desc.task_list.size())
        return Status::InvalidArgument("task_id out of range");

    auto& task = batch_desc.task_list[task_id];
    if (__atomic_load_n(&task.is_finished, __ATOMIC_ACQUIRE)) {
        status.transferred_bytes = task.transferred_bytes;
        if (__atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE) > 0)
            status.s = TransferStatusEnum::FAILED;
        else
            status.s = TransferStatusEnum::COMPLETED;
    } else {
        status.s = TransferStatusEnum::WAITING;
        status.transferred_bytes = task.transferred_bytes;
    }
    return Status::OK();
}

}  // namespace mooncake
