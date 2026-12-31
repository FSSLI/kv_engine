#pragma once

#include <memory>
#include <queue>
#include <string>
#include <vector>
#include "iterator.h"
#include "internal_key.h"

namespace kv {

// 多路归并迭代器：同时遍历多个有序数据源，输出全局有序序列
// 典型场景：MemTable + 多级 SSTable 的 Scan / Compaction
class MergingIterator : public Iterator {
public:
    explicit MergingIterator(std::vector<std::unique_ptr<Iterator>> iterators);

    void SeekToFirst() override;
    void Seek(const Slice& target) override;
    void Next() override;
    bool Valid() const override;
    Slice key() const override;
    Slice value() const override;
    Slice internal_key() const override;
    uint64_t seq() const override;
    int value_type() const override;

private:
    struct HeapItem {
        int index;                  // 对应 iterators_ 的索引
        std::string internal_key;   // 拷贝原始 key，避免 Slice 悬空（SSTable 跨 Block 时）
    };

    struct Compare {
        bool operator()(const HeapItem& a, const HeapItem& b) const {
            // 版本化数据按 (user_key ASC, seq DESC) 比较，
            // 同一 user_key 的最新版本自然先出堆，不再依赖文件传入顺序；
            // 兼容 v1 裸 user_key 与 v2 InternalKey 混排
            int cmp = CompareVersionedKey(Slice(a.internal_key), Slice(b.internal_key));
            if (cmp != 0) {
                // 最小堆：key 字典序大的优先级低（沉底）
                return cmp > 0;
            }
            // 非版本化数据 key 相同时，index 小的优先级更高(先出堆)。
            // 调用方契约:按"数据新→旧"顺序传入迭代器。
            return a.index > b.index;
        }
    };

    void PushIfValid(int index);

    std::vector<std::unique_ptr<Iterator>> iterators_;
    std::priority_queue<HeapItem, std::vector<HeapItem>, Compare> heap_;
    bool valid_;
};

} // namespace kv