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
// 按字节字典序比较即等价于：(user_key ASC, seq DESC, type DESC)
//   - ~seq 大端：seq 越大，~seq 越小 → 同一 user_key 的最新版本排在最前
//   - ~type：kTypeValue(1) 的 ~type=0xFE < kTypeDeletion(0) 的 0xFF
//     → 仅作确定性 tie-break；生产路径为 batch 内每条记录分配独立递增 seq，
//       同一 (user_key, seq) 不会出现 Put/Delete 冲突
//
// 这样 SkipList 与 SSTable data block 都可以直接用现有字节序比较，
// 不需要单独的比较器，也不破坏索引 / Bloom filter 基于 user_key 的语义。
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

// 字节序即 (user_key ASC, seq DESC, type DESC)，保留显式比较便于断言与阅读
inline int CompareInternalKey(const Slice& a, const Slice& b) {
    Slice ua = ExtractUserKey(a);
    Slice ub = ExtractUserKey(b);
    int cmp = ua.compare(ub);
    if (cmp != 0) return cmp;
    uint64_t sa = ExtractSequence(a);
    uint64_t sb = ExtractSequence(b);
    if (sa != sb) return sa > sb ? -1 : 1;   // seq 降序
    ValueType ta = ExtractValueType(a);
    ValueType tb = ExtractValueType(b);
    if (ta != tb) return ta > tb ? -1 : 1;   // type 降序
    return 0;
}

}  // namespace kv
