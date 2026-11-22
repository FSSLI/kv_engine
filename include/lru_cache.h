#pragma once

#include <cstddef>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

namespace kv {

// BlockCache 的 key 设计:(file_number << 32) | block_offset
// - 同一个数据块由「哪个文件 + 文件内偏移」唯一确定
// - file_number 单调递增、永不复用,所以 compaction 删掉旧文件后,
//   旧 key 不会被新数据误命中(只会白占空间,靠 EvictFile 清理)
inline uint64_t MakeBlockCacheKey(uint64_t file_number, uint64_t block_offset) {
    return (file_number << 32) | (block_offset & 0xFFFFFFFFull);
}

// 线程安全的 LRU 缓存,按字节计费,用来缓存 SSTable 的数据块。
//
// 条目类型是 shared_ptr<const std::string>:
//   - 命中时只拷指针(原子引用计数 +1),**不拷 4KB 数据块**。
//     修复前面向 std::string 的 Get 每次命中都整块拷贝,实测比不开缓存还慢
//     (readmissing 588k vs 667k ops/s,p50 1.75us vs 1.32us)。
//   - 条目被驱逐、被覆盖时,正在读的调用方手里的 shared_ptr 仍然保证内存有效,
//     不需要"锁住条目"这种约定。
class LRUCache {
public:
    using Block = std::shared_ptr<const std::string>;

    explicit LRUCache(size_t capacity_bytes);
    ~LRUCache() = default;

    // 插入或覆盖一个缓存条目,必要时按 LRU 顺序驱逐旧条目
    void Put(uint64_t key, Block block);
    // 兼容重载:把 value 拷一份存进缓存(测试/调试用,生产路径请用 Block)
    void Put(uint64_t key, const std::string& value);

    // 命中返回块(引用计数已 +1),未命中返回 nullptr
    Block GetBlock(uint64_t key);

    // 拷贝版,慢路径:仅测试与调试用,生产路径请用 GetBlock
    bool Get(uint64_t key, std::string* value);

    // 驱逐某个 SSTable 文件的全部缓存块(compaction 删除文件时调用)
    void EvictFile(uint64_t file_number);

    void Clear();

    size_t TotalCharge() const;  // 当前已用字节数(恒 <= capacity)
    uint64_t Hits() const;       // 累计命中次数
    uint64_t Misses() const;     // 累计未命中次数

private:
    struct Node {
        uint64_t key;
        Block block;
        size_t charge;  // 该条目计费字节数(= block->size())
    };

    // 调用前必须已持有 mutex_
    void EraseUnlocked(std::list<Node>::iterator it);

    const size_t capacity_;
    size_t usage_ = 0;
    uint64_t hits_ = 0;
    uint64_t misses_ = 0;

    mutable std::mutex mutex_;
    std::list<Node> lru_;  // front = MRU,back = LRU
    std::unordered_map<uint64_t, std::list<Node>::iterator> index_;

    LRUCache(const LRUCache&) = delete;
    LRUCache& operator=(const LRUCache&) = delete;
};

}  // namespace kv
