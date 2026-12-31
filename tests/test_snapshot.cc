#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <string>
#include <unistd.h>
#include "kv_db.h"
#include "internal_key.h"
#include "sstable.h"

using namespace kv;

static std::string TestDir(const std::string& name) {
    return "/tmp/kv_snapshot_" + std::to_string(static_cast<long long>(::getpid())) + "_" + name;
}

static void CleanUp(const std::string& dir) {
    std::string cmd = "rm -rf " + dir;
    int ret = std::system(cmd.c_str());
    (void)ret;
}

static void AssertGet(KVDB* db, const std::string& key,
                      uint64_t snap, const std::string& expected) {
    std::string val;
    KVDB::ReadOptions ro;
    ro.snapshot = snap;
    Status s = db->Get(key, &val, ro);
    if (expected.empty()) {
        assert(s.IsNotFound());
    } else {
        assert(s.ok() && val == expected);
    }
}

void TestInternalKeyOrder() {
    std::cout << "=== TestInternalKeyOrder ===" << std::endl;
    std::string k1 = EncodeInternalKey("apple", 1, kTypeValue);
    std::string k1_v2 = EncodeInternalKey("apple", 2, kTypeValue);
    std::string k1_del = EncodeInternalKey("apple", 3, kTypeDeletion);
    std::string k2 = EncodeInternalKey("banana", 1, kTypeValue);

    assert(ExtractUserKey(k1) == "apple");
    assert(ExtractSequence(k1) == 1);
    assert(ExtractValueType(k1) == kTypeValue);
    assert(ExtractSequence(k1_del) == 3);
    assert(ExtractValueType(k1_del) == kTypeDeletion);

    assert(CompareInternalKey(k1_del, k1_v2) < 0);
    assert(CompareInternalKey(k1_v2, k1) < 0);
    assert(CompareInternalKey(k1, k2) < 0);

    // 前缀陷阱：user_key 互为前缀时，裸字节序会把 "key1" 排到 "key10" 后面
    std::string p1 = EncodeInternalKey("key1", 1, kTypeValue);
    std::string p10 = EncodeInternalKey("key10", 1, kTypeValue);
    assert(p1.compare(p10) > 0);                     // 裸字节序错误
    assert(CompareInternalKey(p1, p10) < 0);         // 比较器纠正

    std::cout << "  PASS: internal key encoding and ordering" << std::endl;
}

void TestSnapshotInMemTable() {
    std::cout << "=== TestSnapshotInMemTable ===" << std::endl;
    std::string dir = TestDir("mem");
    CleanUp(dir);
    {
        KVDB::Options opt;
        opt.dbname = dir;
        std::unique_ptr<KVDB> db;
        assert(KVDB::Open(opt, &db).ok());

        assert(db->Put("k", "v1").ok());
        uint64_t s1 = db->GetSnapshot();

        assert(db->Put("k", "v2").ok());
        uint64_t s2 = db->GetSnapshot();
        assert(db->Delete("k").ok());
        assert(db->Put("k", "v4").ok());

        AssertGet(db.get(), "k", s1, "v1");
        AssertGet(db.get(), "k", s2, "v2");
        AssertGet(db.get(), "k", kMaxSequenceNumber, "v4");

        db->ReleaseSnapshot(s1);
        db->ReleaseSnapshot(s2);
    }
    CleanUp(dir);
    std::cout << "  PASS: multiple snapshots over memtable versions" << std::endl;
}

void TestSnapshotAcrossLayers() {
    std::cout << "=== TestSnapshotAcrossLayers ===" << std::endl;
    std::string dir = TestDir("layers");
    CleanUp(dir);
    {
        KVDB::Options opt;
        opt.dbname = dir;
        std::unique_ptr<KVDB> db;
        assert(KVDB::Open(opt, &db).ok());

        assert(db->Put("k", "v1").ok());
        uint64_t s1 = db->GetSnapshot();

        assert(db->Put("k", "v2").ok());
        assert(db->TEST_FlushMemTable().ok());   // v1/v2 进 L0 SSTable

        assert(db->Put("k", "v3").ok());
        uint64_t s3 = db->GetSnapshot();
        assert(db->Put("k", "v4").ok());

        AssertGet(db.get(), "k", s1, "v1");
        AssertGet(db.get(), "k", s3, "v3");
        AssertGet(db.get(), "k", kMaxSequenceNumber, "v4");

        // 多次 flush 触发自动 compaction；快照仍须看到各自版本
        for (int i = 0; i < 5; ++i) {
            assert(db->Put("pad" + std::to_string(i), std::string(200, 'x')).ok());
            assert(db->TEST_FlushMemTable().ok());
        }
        assert(db->CompactManually().ok());

        AssertGet(db.get(), "k", s1, "v1");
        AssertGet(db.get(), "k", s3, "v3");
        AssertGet(db.get(), "k", kMaxSequenceNumber, "v4");

        db->ReleaseSnapshot(s1);
        db->ReleaseSnapshot(s3);
    }
    CleanUp(dir);
    std::cout << "  PASS: snapshot isolation across memtable / L0 / L1" << std::endl;
}

void TestSnapshotDeleteAndCompaction() {
    std::cout << "=== TestSnapshotDeleteAndCompaction ===" << std::endl;
    std::string dir = TestDir("del");
    CleanUp(dir);
    {
        KVDB::Options opt;
        opt.dbname = dir;
        std::unique_ptr<KVDB> db;
        assert(KVDB::Open(opt, &db).ok());

        assert(db->Put("k", "v1").ok());
        uint64_t before_del = db->GetSnapshot();
        assert(db->Delete("k").ok());
        uint64_t after_del = db->GetSnapshot();

        assert(db->TEST_FlushMemTable().ok());
        assert(db->CompactManually().ok());

        // Compaction 不能把 tombstone 删掉，否则 before_del 快照会"复活" v1
        AssertGet(db.get(), "k", before_del, "v1");
        AssertGet(db.get(), "k", after_del, "");       // NOT_FOUND
        AssertGet(db.get(), "k", kMaxSequenceNumber, "");

        assert(db->Put("k", "v3").ok());
        AssertGet(db.get(), "k", before_del, "v1");
        AssertGet(db.get(), "k", after_del, "");
        AssertGet(db.get(), "k", kMaxSequenceNumber, "v3");

        db->ReleaseSnapshot(before_del);
        db->ReleaseSnapshot(after_del);
        assert(db->TEST_FlushMemTable().ok());
        assert(db->CompactManually().ok());
        AssertGet(db.get(), "k", kMaxSequenceNumber, "v3");
    }
    CleanUp(dir);
    std::cout << "  PASS: tombstone preserved for active snapshots" << std::endl;
}

void TestBatchSequentialSeq() {
    std::cout << "=== TestBatchSequentialSeq ===" << std::endl;
    std::string dir = TestDir("batch");
    CleanUp(dir);
    {
        KVDB::Options opt;
        opt.dbname = dir;
        std::unique_ptr<KVDB> db;
        assert(KVDB::Open(opt, &db).ok());

        // 同一 batch 内对同一个 key 的多次操作必须有递增 seq
        WriteBatch batch;
        batch.Put("k", "first");
        batch.Delete("k");
        batch.Put("k", "last");
        assert(db->Write(&batch).ok());
        AssertGet(db.get(), "k", kMaxSequenceNumber, "last");

        // 快照水位落在 batch 之前：应看不到 batch 内任何记录
        KVDB::ReadOptions ro;
        ro.snapshot = 0;
        AssertGet(db.get(), "k", ro.snapshot, "");
    }
    CleanUp(dir);
    std::cout << "  PASS: per-record seq inside one WriteBatch" << std::endl;
}

void TestSnapshotRecovery() {
    std::cout << "=== TestSnapshotRecovery ===" << std::endl;
    std::string dir = TestDir("reopen");
    CleanUp(dir);
    {
        KVDB::Options opt;
        opt.dbname = dir;
        std::unique_ptr<KVDB> db;
        assert(KVDB::Open(opt, &db).ok());
        assert(db->Put("k", "v1").ok());
        assert(db->Put("k", "v2").ok());
        assert(db->Delete("k").ok());
        assert(db->Put("k", "v4").ok());
    }
    {
        KVDB::Options opt;
        opt.dbname = dir;
        std::unique_ptr<KVDB> db;
        assert(KVDB::Open(opt, &db).ok());
        AssertGet(db.get(), "k", kMaxSequenceNumber, "v4");
        uint64_t snap = db->GetSnapshot();
        assert(db->Put("k", "v5").ok());
        AssertGet(db.get(), "k", snap, "v4");
        AssertGet(db.get(), "k", kMaxSequenceNumber, "v5");
        db->ReleaseSnapshot(snap);
    }
    CleanUp(dir);
    std::cout << "  PASS: WAL recovery restores seq ordering" << std::endl;
}

void TestLegacySSTableCompat() {
    std::cout << "=== TestLegacySSTableCompat ===" << std::endl;
    std::string path = TestDir("legacy") + ".sst";
    CleanUp(path);
    {
        // 旧格式：key 即 user_key，无 seq 后缀
        SSTableBuilder builder(path, 4096, 10);
        assert(builder.Add("alpha", "1").ok());
        assert(builder.Add("beta", "2").ok());
        uint64_t size = 0;
        assert(builder.Finish(&size).ok());
    }
    {
        std::unique_ptr<SSTable> table;
        assert(SSTable::Open(path, &table).ok());
        std::string val;
        uint64_t seq = 999;
        assert(table->Get("alpha", &val, 0, &seq).ok());
        assert(val == "1" && seq == 0);   // 旧文件 seq 视为 0，任意快照可见
        assert(table->Get("beta", &val, 0, &seq).ok());
        assert(val == "2" && seq == 0);
        assert(table->Get("missing", &val).IsNotFound());
    }
    CleanUp(path);
    std::cout << "  PASS: legacy v1 SSTable still readable" << std::endl;
}

int main() {
    TestInternalKeyOrder();
    TestSnapshotInMemTable();
    TestSnapshotAcrossLayers();
    TestSnapshotDeleteAndCompaction();
    TestBatchSequentialSeq();
    TestSnapshotRecovery();
    TestLegacySSTableCompat();
    std::cout << "\nAll snapshot tests passed." << std::endl;
    return 0;
}
