#pragma once

#include <atomic>
#include <cstdlib>
#include <string>
#include <vector>
#include <random>
#include <cstring>
#include "slice.h"
#include "iterator.h"
#include "status.h"
#include "internal_key.h"

namespace kv {

// ============ Slice 已移到 slice.h ============

// 跳表节点
// versioned 模式下 key 存 InternalKey(user_key + ~seq + ~type)，
// 因此同一个 user_key 的多个版本在跳表里是不同节点，按 seq 降序排列。
struct SkipListNode {
    std::string key;
    std::string value;
    uint64_t seq = 0;
    ValueType type = kTypeValue;
    int height;
    std::atomic<SkipListNode*> next_[1];
    SkipListNode() : height(0) {}
    SkipListNode(const SkipListNode&) = delete;
    SkipListNode& operator=(const SkipListNode&) = delete;
};

// 跳表
class SkipList {
public:
    static const int kMaxHeight = 12;
    static const int kBranching = 4;

    SkipList();
    ~SkipList();

    // 兼容旧接口：非版本化模式，同 key 覆盖旧值（现有单元测试依赖此语义）
    void Insert(const std::string& key, const std::string& value);
    bool Contains(const Slice& key, std::string* value) const;

    // 版本化写入：以 InternalKey 插入新版本，永不覆盖旧版本。
    // 一旦调用，整个 SkipList 进入 versioned 模式，不应再与 Insert 混用。
    void InsertVersion(const std::string& user_key,
                       const std::string& value,
                       uint64_t seq,
                       ValueType type);
    // 快照读：返回 user_key 在 seq <= snapshot 中的最大 seq 版本。
    // 返回 true 表示有可见版本（value 为空代表 Deletion）；false 表示没有可见版本。
    bool GetVersion(const Slice& user_key,
                    uint64_t snapshot,
                    std::string* value,
                    uint64_t* found_seq = nullptr,
                    ValueType* found_type = nullptr) const;
    bool versioned() const { return versioned_.load(std::memory_order_acquire); }

    size_t ApproximateMemoryUsage() const;
    // 是否一条记录都没有。注意与 ApproximateMemoryUsage() 的区别:
    // 后者含 head 节点开销,恒 > 0,拿它判空永远为真。
    bool Empty() const;

    // 嵌套类直接在类内声明继承 ::kv::Iterator
    // 注意：::kv::Iterator 明确指定全局命名空间下的 Iterator 基类
    class Iterator : public ::kv::Iterator {
    public:
        explicit Iterator(const SkipList* list);
        void Seek(const Slice& target) override;
        void SeekToFirst() override;
        void Next() override;
        bool Valid() const override;
        Slice key() const override;
        Slice value() const override;
        Slice internal_key() const override;
        uint64_t seq() const override;
        int value_type() const override;
    private:
        const SkipList* list_;
        SkipListNode* node_;
    };

private:
    static size_t NodeSize(int height);
    static SkipListNode* NewNode(const std::string& key,
                                  const std::string& value,
                                  int height,
                                  uint64_t seq = 0,
                                  ValueType type = kTypeValue);
    int RandomHeight();
    void FindPrevNodes(const Slice& key, SkipListNode** prev) const;
    static bool KeyIsLess(const Slice& a, const Slice& b);

    SkipListNode* head_;
    std::atomic<int> max_height_;
    std::mt19937 rnd_;
    std::atomic<size_t> memory_usage_;
    std::atomic<bool> versioned_{false};
};

} // namespace kv