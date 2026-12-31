#include "kv_db.h"
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <sys/stat.h>
#include <unistd.h>
#include "merging_iterator.h"

#ifdef KV_DEBUG
#define DEBUG_LOG(fmt, ...) printf("[DEBUG] " fmt "\n", ##__VA_ARGS__)
#else
#define DEBUG_LOG(fmt, ...) ((void)0)
#endif

namespace kv {

class MemTableInserter : public WriteBatch::SeqHandler {
public:
    explicit MemTableInserter(SkipList* memtable) : memtable_(memtable) {}
    void Put(const std::string& key, const std::string& value, uint64_t seq) override {
        memtable_->InsertVersion(key, value, seq, kTypeValue);
    }
    void Delete(const std::string& key, uint64_t seq) override {
        memtable_->InsertVersion(key, "", seq, kTypeDeletion);
    }
private:
    SkipList* memtable_;
};

Status KVDB::Open(const Options& options, std::unique_ptr<KVDB>* dbptr) {
    struct stat st;
    if (stat(options.dbname.c_str(), &st) != 0) {
        if (mkdir(options.dbname.c_str(), 0755) != 0) {
            return Status::IOError("cannot create db directory: " + options.dbname);
        }
    }

    std::unique_ptr<KVDB> db(new KVDB(options));
    db->version_set_.reset(new VersionSet(options.dbname));
    Status s = db->version_set_->Recover();
    if (!s.ok()) return s;

    s = db->Recover();
    if (!s.ok()) return s;

    db->bg_thread_ = std::thread(&KVDB::BackgroundWork, db.get());

    dbptr->reset(db.release());
    DEBUG_LOG("KVDB::Open: %s", options.dbname.c_str());
    return Status::OK();
}

KVDB::KVDB(const Options& options) : options_(options), memtable_(new SkipList()) {
    // BlockCache:所有 SSTable 读共享一份缓存,0 表示关闭
    if (options_.block_cache_capacity > 0) {
        block_cache_.reset(new LRUCache(options_.block_cache_capacity));
        table_cache_.SetBlockCache(block_cache_.get());
    }
}

KVDB::~KVDB() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        bg_exit_ = true;
    }
    bg_cv_.notify_one();
    if (bg_thread_.joinable()) bg_thread_.join();
}

Status KVDB::OpenNewWAL() {
    uint64_t log_number = version_set_->NewFileNumber();
    char buf[128];
    snprintf(buf, sizeof(buf), "%s/%06lu.log", options_.dbname.c_str(), log_number);
    wal_filename_ = buf;

    std::unique_ptr<WAL> wal;
    Status s = WAL::Create(buf, &wal);
    if (!s.ok()) return s;
    wal->SetSyncOnWrite(wal_sync_on_write_);  // 轮换出的新 WAL 继承压测开关
    wal_ = std::move(wal);

    version_set_->SetLogNumber(log_number);
    return version_set_->WriteSnapshot();  // 持久化 log_number(及此前设置的 prev_log)
}

Status KVDB::Put(const std::string& key, const std::string& value) {
    WriteBatch batch;
    batch.Put(key, value);
    return Write(&batch);
}

Status KVDB::Delete(const std::string& key) {
    WriteBatch batch;
    batch.Delete(key);
    return Write(&batch);
}

Status KVDB::Write(WriteBatch* batch) {
    std::unique_lock<std::mutex> lock(mutex_);  // cv.wait 需要 unique_lock

    // WAL 轮换失败后 DB 进入错误态:旧 WAL 已关闭,再写就是 fwrite(nullptr)
    if (!bg_error_.ok()) return bg_error_;

    if (!batch || batch->Count() == 0) {
        return Status::InvalidArgument("empty batch");
    }

    // 任务②:写前先确保 memtable_ 有空间(满了切 imm_,imm_ 在刷则节流等待)
    Status s = MakeRoomForWrite(&lock);
    if (!s.ok()) return s;

    // batch 内每条记录分配独立递增 seq（与 LevelDB 一致）：
    // 同 batch 内对同一个 key 先 Put 后 Delete 也能按 seq 区分先后顺序。
    uint64_t start_seq = last_sequence_.fetch_add(static_cast<uint64_t>(batch->Count()));

    s = wal_->Append(*batch, start_seq);
    if (!s.ok()) return s;

    MemTableInserter inserter(memtable_.get());
    s = batch->IterateWithSeq(&inserter, start_seq);
    if (!s.ok()) return s;

    return Status::OK();
}

// ============================================================
// TODO(马超) #1:写前确保 mem 有空间 —— 「节流」核心
//
// 伪代码(三个分支的顺序是考点!):
//   while (true) {
//       分支1: if (memtable_->ApproximateMemoryUsage()
//                     <= options_.write_buffer_size)
//                  return Status::OK();       // 有空间:直接放行
//              ⚠️ 必须先查空间!即使 imm_ 正在后台刷,只要 mem 没满
//                 就不等 —— 否则每次写都陪等 IO,异步失去意义。
//       分支2: if (imm_ != nullptr)
//                  imm_done_cv_.wait(*lock); // mem 满 + 后台在刷:等
//              // wait 会原子释放锁,被唤醒后重新拿锁、回到循环顶部复查
//       分支3: else {                         // mem 满 + 后台空闲:切换
//                  SwitchToImmutableLocked();
//                  return Status::OK();       // 新 mem 是空的,必有空间
//              }
//   }
//
// 对应测试:TestWriteStallMakesProgress(死等会超时)、
//           TestDataSurvivesAsyncFlush
// ============================================================
Status KVDB::MakeRoomForWrite(std::unique_lock<std::mutex>* lock) {
    while (true) {
        if (!bg_error_.ok()) return bg_error_;
        if (memtable_->ApproximateMemoryUsage() <= options_.write_buffer_size) {
            return Status::OK();  // 有空间:即使 imm_ 在刷也不等
        }
        if (imm_ != nullptr) {
            imm_done_cv_.wait(*lock);  // mem 满 + 后台在刷:节流
        } else {
            // 切换失败(WAL 打不开)必须把错误传出去,不能假装成功继续写
            return SwitchToImmutableLocked();
        }
    }
}

// ============================================================
// TODO(马超) #2:mem → imm 切换 + WAL 切换(调用方已持 mutex_)
//
// 伪代码(顺序 = 崩溃安全,不要乱):
//   1. wal_->Close();
//   2. uint64_t old_log = version_set_->LogNumber();
//      version_set_->SetPrevLogNumber(old_log);  // manifest 记住旧 log 还有数据在 imm_
//      imm_log_number_ = old_log;                // 落盘后凭它删文件
//   3. imm_ = std::move(memtable_);
//      memtable_.reset(new SkipList());
//   4. Status s = OpenNewWAL();
//      // 现有函数:分配新 log_number + WriteSnapshot,
//      // snapshot 会把 prev_log + 新 log 一起原子持久化
//      if (!s.ok()) DEBUG_LOG("SwitchToImmutable: open WAL failed: %s", ...);
//   5. bg_cv_.notify_one();   // 唤醒后台 flush
//
// 面试必答:为什么 prev_log 必须先随新 WAL 的 snapshot 落盘?
//   崩溃窗口:若新 log 已生效而 prev_log 没记住,崩溃后旧 log 无人重放,
//   imm_ 里的数据直接丢失。Recover() 已实现按 prev_log → log 顺序重放。
// ============================================================
Status KVDB::SwitchToImmutableLocked() {
    wal_->Close();
    uint64_t old_log = version_set_->LogNumber();
    version_set_->SetPrevLogNumber(old_log);
    imm_log_number_ = old_log;

    imm_ = std::move(memtable_);
    memtable_.reset(new SkipList());

    Status s = OpenNewWAL();
    if (!s.ok()) {
        // 旧 WAL 上一步已经 Close()(file_ = nullptr),此时再 Append 就是
        // fwrite(..., nullptr)。记下错误让后续写快速失败,但仍然唤醒后台
        // 把 imm_ 落盘 —— 数据已经在这里,丢了比返回错误严重。
        bg_error_ = s;
        DEBUG_LOG("SwitchToImmutable: open WAL failed: %s", s.ToString().c_str());
        bg_cv_.notify_one();
        return s;
    }
    bg_cv_.notify_one();
    return Status::OK();
}

uint64_t KVDB::GetSnapshot() {
    std::lock_guard<std::mutex> lock(mutex_);
    // last_sequence_ 是下一个待分配序号，已写入的最大序号 = last_sequence_ - 1
    uint64_t snap = last_sequence_.load(std::memory_order_relaxed) - 1;
    active_snapshots_.insert(snap);
    return snap;
}

void KVDB::ReleaseSnapshot(uint64_t snapshot) {
    std::lock_guard<std::mutex> lock(mutex_);
    active_snapshots_.erase(snapshot);
}

uint64_t KVDB::MinActiveSnapshotLocked() const {
    if (active_snapshots_.empty()) return kMaxSequenceNumber;
    return *active_snapshots_.begin();
}

Status KVDB::Get(const std::string& key, std::string* value) {
    return Get(key, value, ReadOptions());
}

Status KVDB::Get(const std::string& key, std::string* value,
                 const ReadOptions& options) {
    std::lock_guard<std::mutex> lock(mutex_);
    const uint64_t snap = options.snapshot;

    // 跨 memtable / imm / 多层 SSTable 收集所有可见版本，取 seq 最大的那个。
    // 不能在第一个命中的层直接返回：层间 seq 区间未必严格有序（尤其 L0 重叠文件）。
    bool found = false;
    uint64_t best_seq = 0;
    std::string best_val;
    bool best_deleted = false;

    auto consider = [&](uint64_t seq, const std::string& val, bool deleted) {
        if (!found || seq > best_seq) {
            found = true;
            best_seq = seq;
            best_val = val;
            best_deleted = deleted;
        }
    };
    // 若已命中 seq == snap（快照水位本身），或命中全局最新已分配 seq，
    // 后续更老的数据源不可能有更大可见版本，可立即终止跨层扫描。
    auto reached_best = [&]() {
        return found && (best_seq == snap ||
                         best_seq == last_sequence_.load(std::memory_order_relaxed) - 1);
    };
    auto finish = [&]() -> Status {
        if (!found || best_deleted || best_val.empty()) {
            return Status::NotFound(best_deleted ? "key deleted" : "key not found");
        }
        if (value) *value = best_val;
        return Status::OK();
    };

    std::string tmp;
    uint64_t seq = 0;
    ValueType type = kTypeValue;

    if (memtable_->versioned()) {
        if (memtable_->GetVersion(key, snap, &tmp, &seq, &type)) {
            consider(seq, tmp, type == kTypeDeletion);
            if (reached_best()) return finish();
        }
    } else if (memtable_->Contains(key, &tmp)) {
        consider(0, tmp, tmp.empty());
        if (reached_best()) return finish();
    }

    if (imm_ != nullptr) {
        tmp.clear();
        if (imm_->versioned()) {
            if (imm_->GetVersion(key, snap, &tmp, &seq, &type)) {
                consider(seq, tmp, type == kTypeDeletion);
                if (reached_best()) return finish();
            }
        } else if (imm_->Contains(key, &tmp)) {
            consider(0, tmp, tmp.empty());
            if (reached_best()) return finish();
        }
    }

    // 查 SSTable：L0 从新到旧逐个查，L1+ 二分查找
    for (int level = 0; level < VersionSet::kMaxLevel; ++level) {
        const auto& files = version_set_->GetLevel(level);
        if (files.empty()) continue;

        if (level == 0) {
            for (auto it = files.rbegin(); it != files.rend(); ++it) {
                std::shared_ptr<SSTable> table;
                Status s = table_cache_.FindTable(it->file_number, options_.dbname, &table);
                // 修复:文件损坏要上报,不能静默跳过当成 NotFound
                if (!s.ok()) return s;
                tmp.clear();
                seq = 0;
                s = table->Get(key, &tmp, snap, &seq);
                if (s.ok()) {
                    consider(seq, tmp, tmp.empty());
                    if (reached_best()) return finish();
                } else if (!s.IsNotFound()) {
                    return s;
                }
            }
        } else {
            int left = 0, right = static_cast<int>(files.size()) - 1;
            while (left <= right) {
                int mid = left + (right - left) / 2;
                const auto& meta = files[mid];
                if (key < meta.smallest) {
                    right = mid - 1;
                } else if (key > meta.largest) {
                    left = mid + 1;
                } else {
                    std::shared_ptr<SSTable> table;
                    Status s = table_cache_.FindTable(meta.file_number, options_.dbname, &table);
                    if (!s.ok()) return s;
                    tmp.clear();
                    seq = 0;
                    s = table->Get(key, &tmp, snap, &seq);
                    if (s.ok()) {
                        consider(seq, tmp, tmp.empty());
                        if (reached_best()) return finish();
                    } else if (!s.IsNotFound()) {
                        return s;
                    }
                    break;
                }
            }
        }
    }

    return finish();
}

// ============================================================
// TODO(马超) #4:后台线程主循环 —— 本任务最核心的一段
//
// 骨架(锁的收放是考点):
//   std::unique_lock<std::mutex> lock(mutex_);
//   while (true) {
//       // 1. 带谓词的 wait(防虚假唤醒 + 防通知丢失):
//       bg_cv_.wait(lock, [this]{ return imm_ != nullptr || bg_exit_; });
//
//       // 2. 有活干活
//       if (imm_ != nullptr) {
//           // a. 持锁取现场(NewFileNumber 动 VersionSet,必须持锁)
//           uint64_t file_number = version_set_->NewFileNumber();
//           uint64_t old_log    = imm_log_number_;
//           SkipList* imm       = imm_.get();
//
//           // b. 释放锁做 IO —— imm_ 只读,前台可并发 Get 它、写新 mem
//           lock.unlock();
//           FileMetaData meta;
//           Status s = WriteLevel0Table(imm, file_number, &meta);
//           lock.lock();
//
//           // c. 持锁收尾
//           if (s.ok()) {
//               version_set_->AddFile(0, meta);
//               version_set_->SetPrevLogNumber(0);
//               s = version_set_->WriteSnapshot();
//               // 先 snapshot 再删旧 WAL(崩溃安全:
//               // 删早了丢数据,留久了只是重放一遍、幂等无害)
//               if (s.ok()) {
//                   char buf[128];
//                   snprintf(buf, sizeof(buf), "%s/%06lu.log",
//                            options_.dbname.c_str(), old_log);
//                   remove(buf);
//               }
//               DEBUG_LOG("AsyncFlush done: file=%lu L0=%d",
//                         file_number, version_set_->NumLevelFiles(0));
//           } else {
//               // 简化:IO 失败也清 imm_ 放行写线程(LevelDB 会转只读模式)
//               DEBUG_LOG("AsyncFlush FAILED: file=%lu", file_number);
//           }
//           imm_.reset();
//           imm_done_cv_.notify_all();   // 叫醒被节流的写线程
//       }
//
//       // 3. 退出条件:要求退出 且 手头的活已干完
//       if (bg_exit_ && imm_ == nullptr) return;
//   }
//
// 面试三连:
//   - wait 为什么带谓词?(虚假唤醒;且 notify 时若条件已满足不该睡死)
//   - IO 为什么释放锁?(不然前台 Get/Put 全程陪等,异步白做)
//   - imm_.reset() 为什么要持锁?(写线程 wait 的谓词在读它)
// ============================================================
void KVDB::BackgroundWork() {
    std::unique_lock<std::mutex> lock(mutex_);
    while (true) {
        // wait 谓词覆盖:有 imm_ 待刷 / 该退出 / 任一层达到 compaction 触发条件。
        // 带 !bg_compacting_ 防止 ManualCompact 正在归并时后台抢跑。
        bg_cv_.wait(lock, [this]{
            return imm_ != nullptr || bg_exit_ ||
                   (!bg_compacting_ && NeedsCompactionLocked());
        });

        if (imm_ != nullptr) {
            uint64_t file_number = version_set_->NewFileNumber();
            uint64_t old_log    = imm_log_number_;
            SkipList* imm       = imm_.get();

            lock.unlock();
            FileMetaData meta{};   // 保证 file_number 等字段有确定初值
            Status s = WriteLevel0Table(imm, file_number, &meta);
            lock.lock();

            if (s.ok() && meta.file_number != 0) {
                version_set_->AddFile(0, meta);
                version_set_->SetPrevLogNumber(0);
                s = version_set_->WriteSnapshot();
                if (s.ok()) {
                    char buf[128];
                    snprintf(buf, sizeof(buf), "%s/%06lu.log",
                             options_.dbname.c_str(), old_log);
                    remove(buf);
                }
                DEBUG_LOG("AsyncFlush done: file=%lu L0=%d",
                          file_number, version_set_->NumLevelFiles(0));
                bg_cv_.notify_one();  // 新落盘的 L0 文件可能已达到 compaction 阈值
            } else if (s.ok()) {
                // 空 imm:没有产出文件。这里既不写 snapshot 也不删旧 WAL ——
                // imm 为空说明那个 WAL 自切换后没收到任何记录,留一个空文件
                // 比冒"万一非空就删了活数据"的风险更划算。
                DEBUG_LOG("AsyncFlush: empty memtable, skip version update");
            } else {
                DEBUG_LOG("AsyncFlush FAILED: file=%lu", file_number);
            }
            imm_.reset();
            imm_done_cv_.notify_all();
        }

        // flush 完(或被 compaction 阈值唤醒)做至多一次 compaction;
        // 回到循环顶部由 wait 谓词决定是否继续向更深层级联。
        if (!bg_exit_ && !bg_compacting_ && NeedsCompactionLocked()) {
            Status cs = RunCompactionLocked(&lock);
            if (!cs.ok()) {
                DEBUG_LOG("Background compaction FAILED: %s", cs.ToString().c_str());
            }
        }

        if (bg_exit_ && imm_ == nullptr) return;
    }
}

// 完整实现已给:imm → SSTable 的纯 IO 部分(从旧 SwitchMemTable 搬迁)。
// 前提:调用时不持锁;imm 只读,遍历期间不会有并发写。
Status KVDB::WriteLevel0Table(SkipList* imm, uint64_t file_number, FileMetaData* meta) {
    char sst_buf[128];
    snprintf(sst_buf, sizeof(sst_buf), "%s/%06lu.sst",
             options_.dbname.c_str(), file_number);

    SSTableBuilder builder(sst_buf, 4096, options_.bloom_bits_per_key);
    SkipList::Iterator iter(imm);
    iter.SeekToFirst();

    std::string first_key, last_key;
    bool first = true;
    while (iter.Valid()) {
        // SSTable 写完整 InternalKey；FileMetaData 范围仍用 user_key
        Status s = builder.AddInternal(iter.internal_key(), iter.value());
        if (!s.ok()) return s;
        if (first) {
            first_key = iter.key().ToString();
            first = false;
        }
        last_key = iter.key().ToString();
        iter.Next();
    }

    if (first) {
        // 空 memtable 不产出 SSTable:builder 没有 Finish,析构时会把半成品删掉,
        // 用 file_number = 0 通知调用方"没有输出文件"。
        // 修复前这里会写出 smallest/largest 均为空串的文件,落进 L0 后
        // 范围计算得到 ["",""],与所有 L1 文件"重叠",导致每次 compaction
        // 都全量重写 L1。
        meta->file_number = 0;
        DEBUG_LOG("WriteLevel0Table: empty memtable, no output file");
        return Status::OK();
    }

    uint64_t file_size = 0;
    Status s = builder.Finish(&file_size);
    if (!s.ok()) return s;

    meta->file_number = file_number;
    meta->file_size = file_size;
    meta->smallest = first_key;
    meta->largest = last_key;
    return Status::OK();
}

// 测试辅助(已写好):强制切换并【同步等】后台落盘完成。
// 注意它本身就是对你 TODO #1/#2/#4 的一次端到端调用。
Status KVDB::TEST_FlushMemTable() {
    std::unique_lock<std::mutex> lock(mutex_);
    // 等上一轮 imm_ 刷完(若有)
    while (imm_ != nullptr) {
        imm_done_cv_.wait(lock);
    }
    if (!memtable_->Empty()) {
        SwitchToImmutableLocked();
        while (imm_ != nullptr) {
            imm_done_cv_.wait(lock);
        }
    }
    return Status::OK();
}

// 测试辅助:等后台彻底空闲(imm_ 刷完 + 各级 compaction 收尾)。
Status KVDB::TEST_WaitForBackground() {
    std::unique_lock<std::mutex> lock(mutex_);
    WaitForIdleLocked(&lock);
    return Status::OK();
}

int KVDB::TEST_NumLevelFiles(int level) {
    std::lock_guard<std::mutex> lock(mutex_);
    return version_set_->NumLevelFiles(level);
}

std::vector<FileMetaData> KVDB::TEST_LevelFiles(int level) {
    std::lock_guard<std::mutex> lock(mutex_);
    return version_set_->GetLevel(level);
}

uint64_t KVDB::TEST_LevelBytes(int level) {
    std::lock_guard<std::mutex> lock(mutex_);
    return LevelBytesLocked(level);
}

// 压测辅助:记录开关并转发给当前 WAL;之后轮换出的新 WAL 在 OpenNewWAL 里继承。
// 持锁与 Put 互斥,避免切换瞬间撞上 wal_ 替换。
void KVDB::SetWALSyncOnWrite(bool on) {
    std::lock_guard<std::mutex> lock(mutex_);
    wal_sync_on_write_ = on;
    wal_->SetSyncOnWrite(on);
}

// 手动 compact:等后台空闲后,把残余 L0 以及所有超阈值的层级依次压到底,
// 返回前没有任何待办 compaction。与后台共用同一条 RunCompactionLocked。
Status KVDB::CompactManually() {
    std::unique_lock<std::mutex> lock(mutex_);
    WaitForIdleLocked(&lock);
    while (version_set_->NumLevelFiles(0) > 0 || NeedsCompactionLocked()) {
        // 只在 L0 非空时强制优先压 L0;L0 空后交给按层容量触发的选路,
        // 否则 force_l0 会让超阈值的 L1+ 永远选不到。
        bool force_l0 = version_set_->NumLevelFiles(0) > 0;
        Status s = RunCompactionLocked(&lock, force_l0);
        if (!s.ok()) return s;
        while (imm_ != nullptr || bg_compacting_) {
            imm_done_cv_.wait(lock);
        }
    }
    return Status::OK();
}

void KVDB::WaitForIdleLocked(std::unique_lock<std::mutex>* lock) {
    while (imm_ != nullptr || bg_compacting_ || NeedsCompactionLocked()) {
        imm_done_cv_.wait(*lock);
    }
}

namespace {

void ComputeFilesRange(const std::vector<FileMetaData>& files,
                       std::string* smallest, std::string* largest) {
    smallest->clear();
    largest->clear();
    for (size_t i = 0; i < files.size(); ++i) {
        if (i == 0) {
            *smallest = files[i].smallest;
            *largest = files[i].largest;
        } else {
            if (files[i].smallest < *smallest) *smallest = files[i].smallest;
            if (files[i].largest > *largest) *largest = files[i].largest;
        }
    }
}

bool FileOverlapsRange(const FileMetaData& meta,
                       const std::string& smallest, const std::string& largest) {
    return !(largest < meta.smallest || smallest > meta.largest);
}

void SelectOverlappingFiles(const std::vector<FileMetaData>& files,
                            const std::string& smallest, const std::string& largest,
                            std::vector<FileMetaData>* out) {
    for (const auto& meta : files) {
        if (FileOverlapsRange(meta, smallest, largest)) {
            out->push_back(meta);
        }
    }
}

std::string SstPath(const std::string& dbname, uint64_t file_number) {
    char buf[128];
    snprintf(buf, sizeof(buf), "%s/%06lu.sst", dbname.c_str(), file_number);
    return std::string(buf);
}

}  // namespace

uint64_t KVDB::LevelBytesLocked(int level) const {
    uint64_t total = 0;
    for (const auto& meta : version_set_->GetLevel(level)) {
        total += meta.file_size;
    }
    return total;
}

uint64_t KVDB::LevelMaxBytesLocked(int level) const {
    if (level <= 0) return 0;  // L0 由文件数触发,不按字节
    uint64_t bytes = options_.level_size_base;
    const uint64_t kMax = std::numeric_limits<uint64_t>::max();
    for (int i = 1; i < level; ++i) {
        if (bytes > kMax / 10) return kMax;
        bytes *= 10;
    }
    return bytes;
}

bool KVDB::NeedsCompactionLocked() const {
    if (version_set_->NumLevelFiles(0) >= kL0CompactionTrigger) return true;
    // 最底层没有下一层可推,只需靠上层逐级下沉
    for (int l = 1; l < VersionSet::kMaxLevel - 1; ++l) {
        if (LevelBytesLocked(l) > LevelMaxBytesLocked(l)) return true;
    }
    return false;
}

// 选择一次 compaction 的输入。前提:已持 mutex_。
//   L0:全部 L0 + 重叠 L1 → L1(读放大优先,L0 文件之间允许互相重叠)
//   L1+:按 compaction_pointer_ 轮转选一个文件 → 与 L+1 重叠文件求不动点,
//        保证删掉输入后两层各自仍满足"层内 key 范围互不重叠"不变式。
bool KVDB::PickCompactionLocked(bool force_l0, CompactionSpec* spec) {
    int level = -1;
    const bool has_l0 = !version_set_->GetLevel(0).empty();
    if ((force_l0 && has_l0) ||
        version_set_->NumLevelFiles(0) >= kL0CompactionTrigger) {
        level = 0;
    } else {
        for (int l = 1; l < VersionSet::kMaxLevel - 1; ++l) {
            if (LevelBytesLocked(l) > LevelMaxBytesLocked(l)) {
                level = l;
                break;
            }
        }
    }
    if (level < 0) return false;

    spec->level = level;
    spec->inputs[0].clear();
    spec->inputs[1].clear();

    if (level == 0) {
        spec->inputs[0] = version_set_->GetLevel(0);
        if (spec->inputs[0].empty()) return false;
        std::string smallest, largest;
        ComputeFilesRange(spec->inputs[0], &smallest, &largest);
        SelectOverlappingFiles(version_set_->GetLevel(1), smallest, largest,
                               &spec->inputs[1]);
        return true;
    }

    const auto& files = version_set_->GetLevel(level);
    if (files.empty()) return false;

    // 轮转:从上次结束位置之后的第一个文件开始;到末尾则回绕
    size_t start = files.size();
    const std::string& ptr = compaction_pointer_[level];
    for (size_t i = 0; i < files.size(); ++i) {
        if (files[i].largest > ptr) {
            start = i;
            break;
        }
    }
    if (start == files.size()) start = 0;
    spec->inputs[0].push_back(files[start]);

    // 不动点扩展:L+1 重叠 → 源层重叠 → 再查 L+1 重叠……
    // 每层文件区间互不重叠且输入只增不减,有限步内必然收敛。
    while (true) {
        const size_t prev_src = spec->inputs[0].size();
        const size_t prev_out = spec->inputs[1].size();

        std::string src_small, src_large;
        ComputeFilesRange(spec->inputs[0], &src_small, &src_large);
        std::vector<FileMetaData> next_out;
        SelectOverlappingFiles(version_set_->GetLevel(level + 1),
                               src_small, src_large, &next_out);
        spec->inputs[1] = std::move(next_out);

        std::string union_small = src_small, union_large = src_large;
        if (!spec->inputs[1].empty()) {
            std::string out_small, out_large;
            ComputeFilesRange(spec->inputs[1], &out_small, &out_large);
            if (out_small < union_small) union_small = out_small;
            if (out_large > union_large) union_large = out_large;
        }

        spec->inputs[0].clear();
        SelectOverlappingFiles(version_set_->GetLevel(level),
                               union_small, union_large, &spec->inputs[0]);

        if (spec->inputs[0].size() == prev_src &&
            spec->inputs[1].size() == prev_out) {
            break;
        }
    }

    std::string chosen_small, chosen_large;
    ComputeFilesRange(spec->inputs[0], &chosen_small, &chosen_large);
    compaction_pointer_[level] = chosen_large;
    return !spec->inputs[0].empty();
}

// 多级 Compaction 核心:选输入 → 放锁归并/切分 → 持锁原子提交。
// 锁节奏与 flush 同款;放锁期间 version_set_ 不变,旧文件仍在盘上,前台 Get 照常工作。
Status KVDB::RunCompactionLocked(std::unique_lock<std::mutex>* lock, bool force_l0) {
    while (bg_compacting_) {
        imm_done_cv_.wait(*lock);
    }

    CompactionSpec spec;
    if (!PickCompactionLocked(force_l0, &spec)) {
        return Status::OK();
    }

    const int src_level = spec.level;
    const int dst_level = src_level + 1;
    const bool bottommost = (dst_level == VersionSet::kMaxLevel - 1);
    const uint64_t min_snap = MinActiveSnapshotLocked();
    const size_t max_file_size = std::max<size_t>(options_.max_file_size, 128);

    // 占坑:等待方(CompactManually / TEST_WaitForBackground)与后台据此互斥
    bg_compacting_ = true;

    // ===== 放锁做 IO:打开输入表 + 归并裁剪 + 按 user_key 边界切分输出 =====
    lock->unlock();

    Status s = Status::OK();
    std::vector<FileMetaData> outputs;

    {
        // Iterator 只持 SSTable 裸指针,必须额外保活 shared_ptr
        std::vector<std::shared_ptr<SSTable>> tables_to_keep_alive;
        std::vector<std::unique_ptr<Iterator>> iters;

        // L0 按"新→旧"顺序输入(非版本化旧文件同 key 时依赖顺序);
        // L1+ 层内不重叠,顺序无关。
        if (src_level == 0) {
            for (auto rit = spec.inputs[0].rbegin(); rit != spec.inputs[0].rend(); ++rit) {
                std::shared_ptr<SSTable> table;
                s = table_cache_.FindTable(rit->file_number, options_.dbname, &table);
                if (!s.ok()) break;
                tables_to_keep_alive.push_back(table);
                iters.emplace_back(table->NewIterator());
            }
        } else {
            for (const auto& meta : spec.inputs[0]) {
                std::shared_ptr<SSTable> table;
                s = table_cache_.FindTable(meta.file_number, options_.dbname, &table);
                if (!s.ok()) break;
                tables_to_keep_alive.push_back(table);
                iters.emplace_back(table->NewIterator());
            }
        }
        for (const auto& meta : spec.inputs[1]) {
            if (!s.ok()) break;
            std::shared_ptr<SSTable> table;
            s = table_cache_.FindTable(meta.file_number, options_.dbname, &table);
            if (!s.ok()) break;
            tables_to_keep_alive.push_back(table);
            iters.emplace_back(table->NewIterator());
        }

        std::unique_ptr<SSTableBuilder> builder;
        uint64_t current_file_number = 0;
        std::string out_first, out_last;
        bool out_has_first = false;
        size_t approx_size = 0;

        auto open_new_builder = [&]() {
            // NewFileNumber 动 VersionSet,必须持锁(前台 WAL 轮换也会分配文件号)
            lock->lock();
            current_file_number = version_set_->NewFileNumber();
            lock->unlock();
            builder.reset(new SSTableBuilder(
                SstPath(options_.dbname, current_file_number), 4096,
                options_.bloom_bits_per_key));
            out_first.clear();
            out_last.clear();
            out_has_first = false;
            approx_size = 0;
        };

        auto finish_current = [&]() -> Status {
            if (!builder || builder->NumEntries() == 0) return Status::OK();
            uint64_t file_size = 0;
            Status st = builder->Finish(&file_size);
            builder.reset();  // 关闭文件;若 Finish 失败,析构会删半成品
            if (!st.ok()) return st;
            FileMetaData meta;
            meta.file_number = current_file_number;
            meta.file_size = file_size;
            meta.smallest = out_first;
            meta.largest = out_last;
            outputs.push_back(meta);
            return Status::OK();
        };

        if (s.ok()) {
            MergingIterator merge(std::move(iters));
            merge.SeekToFirst();

            // 快照感知的多版本裁剪:
            //   - seq > min_snap 全部保留(活跃快照可能看到)
            //   - seq <= min_snap 只留该 user_key 最大 seq 版本(最老快照仍能读)
            //   - tombstone 只在最底层且无活跃快照时可丢弃:
            //     非最底层下面可能还有更老的 SSTable 藏着旧值,丢 tombstone 会"复活"数据。
            // MergingIterator 按 (user_key ASC, seq DESC) 输出,同 key 版本连续出现。
            std::string last_user_key;
            bool kept_below_snap = false;
            while (merge.Valid()) {
                std::string cur_user = merge.key().ToString();
                if (cur_user != last_user_key) {
                    last_user_key = cur_user;
                    kept_below_snap = false;
                }

                uint64_t vs = merge.seq();
                bool is_deletion = merge.value().empty();
                bool keep = false;
                if (vs > min_snap) {
                    keep = true;
                } else if (!kept_below_snap) {
                    kept_below_snap = true;
                    keep = !(bottommost &&
                             min_snap == kMaxSequenceNumber && is_deletion);
                }

                if (keep) {
                    // 输出切分:文件够大且下一条属于新的 user_key,
                    // 保证同一 user_key 的所有版本落在同一个 SSTable 内,
                    // 且相邻输出文件的 user_key 范围严格不重叠。
                    if (builder && approx_size >= max_file_size &&
                        cur_user != out_last) {
                        s = finish_current();
                        if (!s.ok()) break;
                    }
                    if (!builder) {
                        open_new_builder();
                    }
                    std::string ikey = merge.internal_key().ToString();
                    std::string val = merge.value().ToString();
                    s = builder->AddInternal(Slice(ikey), Slice(val));
                    if (!s.ok()) break;
                    if (!out_has_first) {
                        out_first = cur_user;
                        out_has_first = true;
                    }
                    out_last = cur_user;
                    approx_size += ikey.size() + val.size() + 16;
                }
                merge.Next();
            }

            if (s.ok()) {
                s = finish_current();
            }
        }
    }  // builders 已析构,失败时的半成品文件已自动删除

    // ===== 持锁提交:版本变更 + 驱逐缓存 + 删旧文件,一个临界区完成 =====
    lock->lock();

    if (!s.ok()) {
        // IO 失败:清掉本次新生成但尚未进版本的所有输出文件
        for (const auto& meta : outputs) {
            remove(SstPath(options_.dbname, meta.file_number).c_str());
        }
    } else {
        for (const auto& meta : spec.inputs[0]) {
            version_set_->RemoveFile(src_level, meta.file_number);
            table_cache_.Evict(meta.file_number);
        }
        for (const auto& meta : spec.inputs[1]) {
            version_set_->RemoveFile(dst_level, meta.file_number);
            table_cache_.Evict(meta.file_number);
        }
        for (const auto& meta : outputs) {
            version_set_->AddFile(dst_level, meta);
        }

        s = version_set_->WriteSnapshot();
        if (s.ok()) {
            // snapshot 落盘后才删旧 SSTable(与 WAL 同款崩溃安全顺序)
            for (const auto& meta : spec.inputs[0]) {
                remove(SstPath(options_.dbname, meta.file_number).c_str());
            }
            for (const auto& meta : spec.inputs[1]) {
                remove(SstPath(options_.dbname, meta.file_number).c_str());
            }
        } else {
            // manifest 写入失败:新文件未入版本,清理避免孤儿
            for (const auto& meta : outputs) {
                remove(SstPath(options_.dbname, meta.file_number).c_str());
            }
        }
    }

    // 收尾:无论成败都要清标志 + 通知,否则等待方睡死
    bg_compacting_ = false;
    imm_done_cv_.notify_all();
    bg_cv_.notify_one();  // 级联:输出可能让下一层超过阈值

    DEBUG_LOG("KVDB::RunCompaction: L%d->L%d inputs=%zu/%zu outputs=%zu L0=%d L1=%d L2=%d",
              src_level, dst_level, spec.inputs[0].size(), spec.inputs[1].size(),
              s.ok() ? outputs.size() : 0,
              version_set_->NumLevelFiles(0), version_set_->NumLevelFiles(1),
              version_set_->NumLevelFiles(2));
    return s;
}

Status KVDB::Recover() {
    uint64_t log_number = version_set_->LogNumber();
    uint64_t prev_log = version_set_->PrevLogNumber();

    // 先重放 prev_log(任务②:对应崩溃时 imm_ 还没落盘的那个旧 WAL)
    if (prev_log > 0) {
        char buf[128];
        snprintf(buf, sizeof(buf), "%s/%06lu.log", options_.dbname.c_str(), prev_log);
        Status s = RecoverLogFile(buf);
        if (!s.ok() && !s.IsNotFound()) return s;
    }

    // 重放当前活跃的 WAL
    if (log_number > 0) {
        char buf[128];
        snprintf(buf, sizeof(buf), "%s/%06lu.log", options_.dbname.c_str(), log_number);
        Status s = RecoverLogFile(buf);
        if (!s.ok() && !s.IsNotFound()) return s;

        // 继续追加写同一个 WAL 文件（数据安全：MemTable 里的数据仍受 WAL 保护）
        std::unique_ptr<WAL> wal;
        s = WAL::OpenForAppend(buf, &wal);
        if (!s.ok()) return s;
        wal_ = std::move(wal);
        wal_filename_ = buf;
        return Status::OK();
    }

    // 全新数据库
    return OpenNewWAL();
}

Status KVDB::RecoverLogFile(const std::string& filename) {
    std::unique_ptr<WAL> wal;
    Status s = WAL::OpenForRead(filename, &wal);
    if (s.IsNotFound()) return Status::OK();  // 文件不存在，正常
    if (!s.ok()) return s;

    uint64_t seq = 0;
    WriteBatch batch;
    uint64_t max_seq = 0;

    while (wal->ReadNext(&seq, &batch)) {
        MemTableInserter inserter(memtable_.get());
        s = batch.IterateWithSeq(&inserter, seq);
        if (!s.ok()) return s;
        uint64_t batch_last_seq = seq + static_cast<uint64_t>(batch.Count()) - 1;
        if (batch_last_seq > max_seq) max_seq = batch_last_seq;
    }

    // 恢复序列号：下一条写入用 max_seq + 1
    last_sequence_.store(max_seq + 1);
    return Status::OK();
}

}  // namespace kv
