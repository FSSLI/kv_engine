#pragma once

#include <cstdint>
#include <string>
#include "slice.h"
#include "write_batch.h"

namespace kv {

// 快照读的序号上界:任何实际写入的 seq 都小于它
constexpr uint64_t kMaxSequenceNumber = ~static_cast<uint64_t>(0);

// 复用 WriteBatch 的操作类型作为 MVCC 版本类型
using ValueType = RecordType;

// InternalKey 布局（9 字节后缀，二进制安全）：
//   [user_key][~seq: 8B 大端][~type: 1B]
//
// 排序语义：(user_key ASC, seq DESC, type DESC)
//   - ~seq 大端：同一 user_key 下 seq 越大，~seq 越小 → 最新版本排在前
//   - ~type：kTypeValue(1) 的 ~type=0xFE < kTypeDeletion(0) 的 0xFF
//     → 仅作确定性 tie-break；生产路径为 batch 内每条记录分配独立递增 seq
//
// 重要：不能直接拿 std::string / Slice 的裸字节序比较！
// 当两个 user_key 互为前缀（如 "key1" 与 "key10"）时，"key1" 的第 5 个字节
// 是 ~seq 高位（通常 0xFF），会排到 "key10" 的 '0'(0x30) 后面。
// 因此跳表、SSTable 递增校验、索引二分、归并堆必须用 CompareVersionedKey
// 先比 user_key 字典序、再比 seq 降序（与 LevelDB InternalKeyComparator 同源）。
constexpr size_t kInternalKeySuffixSize = 9;

inline void EncodeBigEndian64(std::string* dst, uint64_t v) {
    for (int shift = 56; shift >= 0; shift -= 8) {
        dst->push_back(static_cast<char>((v >> shift) & 0xff));
    }
}

inline uint64_t DecodeBigEndian64(const char* ptr) {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) {
        v = (v << 8) | static_cast<uint64_t>(static_cast<uint8_t>(ptr[i]));
    }
    return v;
}

inline std::string EncodeInternalKey(const Slice& user_key,
                                     uint64_t seq,
                                     ValueType type) {
    std::string out;
    out.reserve(user_key.size() + kInternalKeySuffixSize);
    out.append(user_key.data(), user_key.size());
    EncodeBigEndian64(&out, ~seq);
    out.push_back(static_cast<char>(~static_cast<uint8_t>(type)));
    return out;
}

inline Slice ExtractUserKey(const Slice& ikey) {
    return Slice(ikey.data(), ikey.size() - kInternalKeySuffixSize);
}

inline uint64_t ExtractSequence(const Slice& ikey) {
    return ~DecodeBigEndian64(ikey.data() + ikey.size() - kInternalKeySuffixSize);
}

inline ValueType ExtractValueType(const Slice& ikey) {
    return static_cast<ValueType>(
        ~static_cast<uint8_t>(ikey.data()[ikey.size() - 1]));
}

// 分裂一个键：长度 <= 9 视为纯 user_key（旧格式 / 查找下界，seq=0）
struct ParsedKey {
    Slice user_key;
    uint64_t seq;
    ValueType type;
};

inline ParsedKey ParseVersionedKey(const Slice& key) {
    if (key.size() > kInternalKeySuffixSize) {
        return {ExtractUserKey(key), ExtractSequence(key), ExtractValueType(key)};
    }
    return {key, 0, kTypeValue};
}

// 统一比较器：(user_key ASC, seq DESC, type DESC)
// 兼容 v1 裸 user_key（短键，seq=0）与 v2 InternalKey 混排。
inline int CompareVersionedKey(const Slice& a, const Slice& b) {
    ParsedKey pa = ParseVersionedKey(a);
    ParsedKey pb = ParseVersionedKey(b);
    int cmp = pa.user_key.compare(pb.user_key);
    if (cmp != 0) return cmp;
    if (pa.seq != pb.seq) return pa.seq > pb.seq ? -1 : 1;   // seq 降序
    if (pa.type != pb.type) return pa.type > pb.type ? -1 : 1; // type 降序
    return 0;
}

// 完整 InternalKey 之间的比较（测试与断言用）
inline int CompareInternalKey(const Slice& a, const Slice& b) {
    return CompareVersionedKey(a, b);
}

// 构造某个 user_key 的查找下界：seq = kMaxSequenceNumber 的最大版本，
// 在 (user_key ASC, seq DESC) 序中排在该 user_key 所有版本的最前面。
inline std::string InternalKeySeekLowerBound(const Slice& user_key) {
    return EncodeInternalKey(user_key, kMaxSequenceNumber, kTypeValue);
}

}  // namespace kv
