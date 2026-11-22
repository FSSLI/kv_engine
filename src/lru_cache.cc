#include "lru_cache.h"

namespace kv {

LRUCache::LRUCache(size_t capacity_bytes)
    : capacity_(capacity_bytes) {
}

LRUCache::Block LRUCache::GetBlock(uint64_t key) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = index_.find(key);
    if (it == index_.end()) {
        misses_++;
        return nullptr;
    }
    lru_.splice(lru_.begin(), lru_, it->second);
    hits_++;
    return it->second->block;  // shared_ptr 拷贝:引用计数 +1,不拷数据
}

bool LRUCache::Get(uint64_t key, std::string* value) {
    Block block = GetBlock(key);
    if (!block) return false;
    *value = *block;
    return true;
}

void LRUCache::EraseUnlocked(std::list<Node>::iterator it) {
    usage_ -= it->charge;
    index_.erase(it->key);
    lru_.erase(it);
}

void LRUCache::Put(uint64_t key, Block block) {
    if (!block) return;

    std::lock_guard<std::mutex> lock(mutex_);
    const size_t charge = block->size();

    // 单条比整个缓存还大:直接不缓存,既不报错也不会驱逐死循环
    if (charge > capacity_) return;

    // 覆盖语义:先把旧条目(及其 charge)清掉,再按新值走正常插入
    auto it = index_.find(key);
    if (it != index_.end()) {
        EraseUnlocked(it->second);
    }

    while (usage_ + charge > capacity_ && !lru_.empty()) {
        EraseUnlocked(--lru_.end());
    }

    lru_.push_front({key, std::move(block), charge});
    index_[key] = lru_.begin();
    usage_ += charge;
}

void LRUCache::Put(uint64_t key, const std::string& value) {
    Put(key, std::make_shared<const std::string>(value));
}

void LRUCache::EvictFile(uint64_t file_number) {
    // 与 Get/Put 走同一把锁:EvictFile 会改 lru_/index_/usage_,
    // 不加锁在并发读路径下就是数据竞争(修复前漏了这一行)
    std::lock_guard<std::mutex> lock(mutex_);
    for(auto it = index_.begin(); it != index_.end();){
        if((it->first >> 32) == file_number){
            usage_ -= it->second->charge;
            lru_.erase(it->second);
            it = index_.erase(it);
        }else{
            it++;
        }
    }
}

void LRUCache::Clear() {
    std::lock_guard<std::mutex> lock(mutex_);
    lru_.clear();
    index_.clear();
    usage_ = 0;
}

size_t LRUCache::TotalCharge() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return usage_;
}

uint64_t LRUCache::Hits() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return hits_;
}

uint64_t LRUCache::Misses() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return misses_;
}

}  // namespace kv
