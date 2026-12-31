#pragma once

#include "slice.h"

namespace kv {

class Iterator {
public:
    virtual ~Iterator() {}
    virtual void SeekToFirst() = 0;
    virtual void Seek(const Slice& target) = 0;
    virtual void Next() = 0;
    virtual bool Valid() const = 0;
    // 旧实现返回原始 key；版本化实现返回 user_key
    virtual Slice key() const = 0;
    virtual Slice value() const = 0;

    // MVCC 扩展：默认兼容非版本化数据源（seq=0、kTypeValue=1）
    // 版本化实现应返回完整 InternalKey 及其 seq/type，供归并按 seq 降序排序
    virtual Slice internal_key() const { return key(); }
    virtual uint64_t seq() const { return 0; }
    virtual int value_type() const { return 1; }
};

} // namespace kv