#pragma once

#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>
#include "internal_key.h"
#include "memtable.h"
#include "lru_cache.h"
#include "sstable.h"
#include "status.h"
#include "version_set.h"
#include "wal.h"
#include "write_batch.h"

namespace kv {

class KVDB {
public:
    struct Options {
        size_t write_buffer_size = 4 * 1024 * 1024;
        size_t block_cache_capacity = 8 * 1024 * 1024;  // BlockCache 容量,0 = 关闭
        int bloom_bits_per_key = 10;  // 布隆过滤器位数/key,0 = 关闭(理论误判率 ~1%)
        std::string dbname = "/tmp/kv_db";
        // 多级 Compaction 参数(对照 LevelDB):
        //   L0 按文件数触发(kL0CompactionTrigger),L1..L6 按总字节触发:
        //   level_max_bytes(L) = level_size_base * 10^(L-1)
        //   每层输出按 max_file_size 切分成多个互不重叠的 SSTable。
        size_t max_file_size = 2 * 1024 * 1024;
        size_t level_size_base = 10 * 1024 * 1024;
    };

    static Status Open(const Options& options, std::unique_ptr<KVDB>* dbptr);
    ~KVDB();

    // 快照读选项：snapshot = kMaxSequenceNumber 表示读当前最新可见版本
    struct ReadOptions {
        uint64_t snapshot = kMaxSequenceNumber;
    };

    Status Put(const std::string& key, const std::string& value);
    Status Get(const std::string& key, std::string* value);
    Status Get(const std::string& key, std::string* value,
               const ReadOptions& options);
    Status Delete(const std::string& key);
    Status Write(WriteBatch* batch);

    // 申请/释放快照：快照只保存一个 seq 水位，不复制数据。
    // 活跃快照决定 Compaction 能回收到多老的旧版本。
    uint64_t GetSnapshot();
    void ReleaseSnapshot(uint64_t snapshot);

    // 测试辅助:强制把当前 memtable 刷成 L0 SSTable,并等后台落盘完成
    Status TEST_FlushMemTable();

    // 任务③测试辅助:等后台把手头所有活干完(imm_ 刷完 + 正在进行的 compaction 收尾)
    Status TEST_WaitForBackground();
    // 任务③测试辅助:查看某层当前的 SSTable 数量(用于断言自动 compaction 是否触发)
    int TEST_NumLevelFiles(int level);
    // 多级 Compaction 测试辅助:查看某层文件元信息与总字节
    std::vector<FileMetaData> TEST_LevelFiles(int level);
    uint64_t TEST_LevelBytes(int level);

    Status CompactManually();

    // 压测辅助:开关 WAL 每次 Append 后的 fsync(默认开,生产语义不变)。
    // 记录在 wal_sync_on_write_ 上,WAL 轮换(memtable 写满切换)后依然生效。
    void SetWALSyncOnWrite(bool on);

private:
    explicit KVDB(const Options& options);

    // ===== Week 3 任务②:双 MemTable + 后台异步 flush =====
    //
    // 写路径分工(对照 LevelDB DBImpl::MakeRoomForWrite 的简化版):
    //   Write → MakeRoomForWrite(满了就切 imm_/必要时节流) → 写 WAL → 写 memtable_
    //   后台线程 BackgroundWork:拿 imm_ → WriteLevel0Table(纯 IO,不持锁) → 收尾
    //
    // imm_ 生命周期(全部在 mutex_ 保护下变更):
    //   nullptr --[MakeRoomForWrite 切换]--> 非空 --[BackgroundWork 落盘完成]--> nullptr
    Status MakeRoomForWrite(std::unique_lock<std::mutex>* lock);
    // 前提:调用方已持 mutex_。WAL 轮换失败时返回错误并置 bg_error_,
    // 之后写路径立即失败(旧 WAL 已关闭,不能继续写)。
    Status SwitchToImmutableLocked();
    void   BackgroundWork();            // 后台线程主循环
    // imm → SSTable 纯 IO。前提:调用时不持锁;imm 只读。
    // file_number 由调用方(持锁时)提前分配,meta 为出参。
    Status WriteLevel0Table(SkipList* imm, uint64_t file_number, FileMetaData* meta);

    // ===== 多级 Compaction =====
    //
    // 调度(与 flush 共用一个后台线程,顺序:先刷 imm_ 保数据安全,再 compact):
    //   L0 文件数 >= kL0CompactionTrigger → L0 全部 + 重叠 L1 → L1
    //   L1..L5 总字节 > level_max_bytes(L) → 轮转选一个文件 + 重叠 L+1 → L+1
    // 输出按 max_file_size 在 user_key 边界切分成多个互不重叠的 SSTable。
    //
    // 调用前提:调用方已持 mutex_(*lock)。内部在归并 IO 期间放锁让前台正常跑,
    // 版本变更(AddFile/RemoveFile/WriteSnapshot/删文件)重新持锁原子提交。
    // bg_compacting_ 标志:防止 CompactManually 与后台 compaction 撞车。
    struct CompactionSpec {
        int level = 0;                        // 输入层
        std::vector<FileMetaData> inputs[2];  // [0]=输入层, [1]=输出层(level+1)
    };
    bool NeedsCompactionLocked() const;
    uint64_t LevelBytesLocked(int level) const;
    uint64_t LevelMaxBytesLocked(int level) const;
    bool PickCompactionLocked(bool force_l0, CompactionSpec* spec);
    Status RunCompactionLocked(std::unique_lock<std::mutex>* lock, bool force_l0 = false);
    // 等待后台空闲(imm_ 为空、无正在进行的 compaction、无待办 compaction)。前提:已持锁。
    void WaitForIdleLocked(std::unique_lock<std::mutex>* lock);

    static constexpr int kL0CompactionTrigger = 4;  // 对照 LevelDB config::kL0_CompactionTrigger

    // 前提:调用方已持 mutex_。无活跃快照时返回 kMaxSequenceNumber。
    uint64_t MinActiveSnapshotLocked() const;

    Status OpenNewWAL();

    Status Recover();
    Status RecoverLogFile(const std::string& filename);

    Options options_;
    std::mutex mutex_;

    std::unique_ptr<SkipList> memtable_;
    std::unique_ptr<SkipList> imm_;     // 只读 memtable,等待后台落盘;nullptr = 空闲

    std::unique_ptr<WAL> wal_;
    std::string wal_filename_;
    bool wal_sync_on_write_ = true;   // 压测开关:WAL Append 后是否 fsync,跨 WAL 轮换保持
    std::atomic<uint64_t> last_sequence_{1};
    std::set<uint64_t> active_snapshots_;   // 活跃快照水位（mutex_ 保护）

    // 任务②:后台线程与同步原语
    std::thread bg_thread_;
    std::condition_variable bg_cv_;         // 前台 → 后台:有 imm_ 待刷 / 该退出了
    std::condition_variable imm_done_cv_;   // 后台 → 前台:imm_ 已清空
    bool bg_exit_ = false;                  // 置位后后台干完手头的活就退出
    uint64_t imm_log_number_ = 0;           // imm_ 对应的旧 WAL 文件号(落盘后凭它删文件)
    bool bg_compacting_ = false;            // 任务③:后台 compaction 进行中(前台手动 compact 要等它)
    Status bg_error_;                       // WAL 轮换失败等致命错误:非 ok 时写路径立即失败

    // L1+ 轮转压缩游标:记录每层上次压缩到的 user_key,避免反复压最左端
    std::string compaction_pointer_[VersionSet::kMaxLevel];

    std::unique_ptr<VersionSet> version_set_;
    // 注意声明顺序:block_cache_ 必须在 table_cache_ 之前。
    // KVDB 析构时成员逆序销毁,SSTable(经 TableCache 持有)引用
    // block_cache_ 的裸指针,缓存必须比引用它的 SSTable 活得久。
    std::unique_ptr<LRUCache> block_cache_;
    TableCache table_cache_;
};

}  // namespace kv
