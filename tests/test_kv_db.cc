#include <iostream>
#include <cassert>
#include <cstdio>
#include <cstring>
#include <string>
#include "kv_db.h"

using namespace kv;

const std::string kTestDir = "/tmp/kv_db_test";

void CleanUp() {
    std::string cmd = "rm -rf " + kTestDir;
    int ret = system(cmd.c_str());
    (void)ret;
}

void TestBasicPutGet() {
    std::cout << "=== TestBasicPutGet ===" << std::endl;
    CleanUp();

    KVDB::Options options;
    options.dbname = kTestDir;
    options.write_buffer_size = 1024 * 1024;

    std::unique_ptr<KVDB> db;
    Status s = KVDB::Open(options, &db);
    assert(s.ok());

    s = db->Put("hello", "world");
    assert(s.ok());

    std::string value;
    s = db->Get("hello", &value);
    assert(s.ok() && value == "world");

    s = db->Get("notexist", &value);
    assert(s.IsNotFound());

    std::cout << "  PASS: basic put/get" << std::endl;
}

void TestDelete() {
    std::cout << "=== TestDelete ===" << std::endl;
    CleanUp();

    KVDB::Options options;
    options.dbname = kTestDir;
    options.write_buffer_size = 1024 * 1024;

    std::unique_ptr<KVDB> db;
    Status s = KVDB::Open(options, &db);
    assert(s.ok());

    s = db->Put("key1", "value1");
    assert(s.ok());

    s = db->Delete("key1");
    assert(s.ok());

    std::string value;
    s = db->Get("key1", &value);
    assert(s.IsNotFound());

    std::cout << "  PASS: delete" << std::endl;
}

void TestFlushAndReadSSTable() {
    std::cout << "=== TestFlushAndReadSSTable ===" << std::endl;
    CleanUp();

    KVDB::Options options;
    options.dbname = kTestDir;
    options.write_buffer_size = 1024 * 1024;

    std::unique_ptr<KVDB> db;
    Status s = KVDB::Open(options, &db);
    assert(s.ok());

    // 写入数据
    for (int i = 0; i < 100; ++i) {
        char key[32], value[32];
        snprintf(key, sizeof(key), "key%04d", i);
        snprintf(value, sizeof(value), "value%04d", i);
        s = db->Put(key, value);
        assert(s.ok());
    }

    // 手动 flush 到 SSTable
    s = db->TEST_FlushMemTable();
    assert(s.ok());

    // 从 SSTable 读取（MemTable 已清空）
    for (int i = 0; i < 100; ++i) {
        char key[32], expected[32];
        snprintf(key, sizeof(key), "key%04d", i);
        snprintf(expected, sizeof(expected), "value%04d", i);
        std::string value;
        s = db->Get(key, &value);
        assert(s.ok() && value == expected);
    }

    std::cout << "  PASS: flush and read from sstable" << std::endl;
}

void TestAutoFlush() {
    std::cout << "=== TestAutoFlush ===" << std::endl;
    CleanUp();

    KVDB::Options options;
    options.dbname = kTestDir;
    options.write_buffer_size = 512;  // 512 bytes，容易触发自动切换

    std::unique_ptr<KVDB> db;
    Status s = KVDB::Open(options, &db);
    assert(s.ok());

    // 写入大量数据，触发自动 MemTable 切换
    for (int i = 0; i < 500; ++i) {
        char key[32], value[256];
        snprintf(key, sizeof(key), "key%04d", i);
        memset(value, 'x', sizeof(value) - 1);
        value[sizeof(value) - 1] = '\0';
        s = db->Put(key, value);
        assert(s.ok());
    }

    // 验证所有数据可读（部分在 MemTable，部分在 SSTable）
    for (int i = 0; i < 500; ++i) {
        char key[32];
        snprintf(key, sizeof(key), "key%04d", i);
        std::string value;
        s = db->Get(key, &value);
        assert(s.ok());
        assert(value.size() == 255);
    }

    std::cout << "  PASS: auto flush" << std::endl;
}

void TestRecover() {
    std::cout << "=== TestRecover ===" << std::endl;
    CleanUp();

    // 第一轮：打开 DB，写入数据，**不刷盘**，直接关闭
    {
        KVDB::Options options;
        options.dbname = kTestDir;
        options.write_buffer_size = 10 * 1024 * 1024;  // 10MB，不触发自动刷盘

        std::unique_ptr<KVDB> db;
        Status s = KVDB::Open(options, &db);
        assert(s.ok());

        for (int i = 0; i < 100; ++i) {
            char key[32], value[32];
            snprintf(key, sizeof(key), "key%04d", i);
            snprintf(value, sizeof(value), "value%04d", i);
            s = db->Put(key, value);
            assert(s.ok());
        }
        // db 在这里析构，MemTable 数据在内存中消失，但 WAL 已落盘
    }

    // 第二轮：重新打开 DB，验证 WAL 重放恢复
    {
        KVDB::Options options;
        options.dbname = kTestDir;
        options.write_buffer_size = 10 * 1024 * 1024;

        std::unique_ptr<KVDB> db;
        Status s = KVDB::Open(options, &db);
        assert(s.ok());

        for (int i = 0; i < 100; ++i) {
            char key[32], expected[32];
            snprintf(key, sizeof(key), "key%04d", i);
            snprintf(expected, sizeof(expected), "value%04d", i);
            std::string value;
            s = db->Get(key, &value);
            assert(s.ok() && value == expected);
        }
    }

    std::cout << "  PASS: recover from WAL" << std::endl;
}

void TestCompactManually() {
    std::cout << "=== TestCompactManually ===" << std::endl;
    CleanUp();

    KVDB::Options options;
    options.dbname = kTestDir;
    options.write_buffer_size = 512;  // 512 bytes，快速产生多个 L0 文件

    std::unique_ptr<KVDB> db;
    Status s = KVDB::Open(options, &db);
    assert(s.ok());

    // 写入 500 条，触发多次自动 MemTable 切换
    for (int i = 0; i < 500; ++i) {
        char key[32], value[64];
        snprintf(key, sizeof(key), "key%04d", i);
        memset(value, 'x', sizeof(value) - 1);
        value[sizeof(value) - 1] = '\0';
        s = db->Put(key, value);
        assert(s.ok());
    }

    // 手动 Compaction L0→L1
    s = db->CompactManually();
    assert(s.ok());

    // 验证所有数据可读
    for (int i = 0; i < 500; ++i) {
        char key[32];
        snprintf(key, sizeof(key), "key%04d", i);
        std::string value;
        s = db->Get(key, &value);
        assert(s.ok());
        assert(value.size() == 63);
    }

    std::cout << "  PASS: manual compaction" << std::endl;
}

void TestDeleteAfterFlush() {
    std::cout << "=== TestDeleteAfterFlush ===" << std::endl;
    CleanUp();

    KVDB::Options options;
    options.dbname = kTestDir;
    options.write_buffer_size = 1024 * 1024;

    std::unique_ptr<KVDB> db;
    Status s = KVDB::Open(options, &db);
    assert(s.ok());

    s = db->Put("key1", "value1");
    assert(s.ok());

    s = db->Delete("key1");
    assert(s.ok());

    // 强制刷盘，让 Delete 标记进入 SSTable
    s = db->TEST_FlushMemTable();
    assert(s.ok());

    // 从 SSTable 读取，应返回 NotFound
    std::string value;
    s = db->Get("key1", &value);
    assert(s.IsNotFound());

    std::cout << "  PASS: delete after flush" << std::endl;
}

void TestCompactionDeduplication() {
    std::cout << "=== TestCompactionDeduplication ===" << std::endl;
    CleanUp();

    KVDB::Options options;
    options.dbname = kTestDir;
    options.write_buffer_size = 512;  // 小 buffer，快速产生多个 L0 文件

    std::unique_ptr<KVDB> db;
    Status s = KVDB::Open(options, &db);
    assert(s.ok());

    // 写入 key1，然后覆盖，再覆盖
    s = db->Put("key1", "v1");
    assert(s.ok());
    s = db->Put("key1", "v2");
    assert(s.ok());
    s = db->Put("key1", "v3");
    assert(s.ok());

    // 再写一些其他 key，触发自动 flush
    for (int i = 0; i < 500; ++i) {
        char key[32], value[64];
        snprintf(key, sizeof(key), "key%04d", i);
        memset(value, 'x', sizeof(value) - 1);
        value[sizeof(value) - 1] = '\0';
        db->Put(key, value);
    }

    // 手动 Compaction
    s = db->CompactManually();
    assert(s.ok());

    // 验证 key1 只有最新版本 v3
    std::string value;
    s = db->Get("key1", &value);
    assert(s.ok() && value == "v3");

    std::cout << "  PASS: compaction deduplication" << std::endl;
}

// 回归测试(7.20 P0 bug):同 key 跨两次 flush 产生多版本,
// Compaction 后必须保留最新值,而不是旧值"复活"
void TestCompactionCrossFlushOverwrite() {
    std::cout << "=== TestCompactionCrossFlushOverwrite ===" << std::endl;
    CleanUp();

    KVDB::Options options;
    options.dbname = kTestDir;

    std::unique_ptr<KVDB> db;
    Status s = KVDB::Open(options, &db);
    assert(s.ok());

    // 同一 key 写两次,各 flush 成一个 L0 文件(旧版本在 file1,新版本在 file2)
    s = db->Put("k", "v1_old");
    assert(s.ok());
    s = db->TEST_FlushMemTable();
    assert(s.ok());

    s = db->Put("k", "v2_new");
    assert(s.ok());
    s = db->TEST_FlushMemTable();
    assert(s.ok());

    // Compaction 前确认读到的是新值
    std::string value;
    s = db->Get("k", &value);
    assert(s.ok() && value == "v2_new");

    // 手动 Compaction L0→L1
    s = db->CompactManually();
    assert(s.ok());

    // 关键断言:Compaction 后仍是新值(修复前这里会读到 v1_old)
    value.clear();
    s = db->Get("k", &value);
    assert(s.ok() && value == "v2_new");

    // 再 reopen 验证落盘后依然正确
    db.reset();
    s = KVDB::Open(options, &db);
    assert(s.ok());
    value.clear();
    s = db->Get("k", &value);
    assert(s.ok() && value == "v2_new");

    std::cout << "  PASS: compaction keeps newest version across flushes" << std::endl;
}

// 回归测试:Compaction 输入全是 tombstone 时不应产生空 range 的 L1 文件
void TestCompactionAllTombstones() {
    std::cout << "=== TestCompactionAllTombstones ===" << std::endl;
    CleanUp();

    KVDB::Options options;
    options.dbname = kTestDir;

    std::unique_ptr<KVDB> db;
    Status s = KVDB::Open(options, &db);
    assert(s.ok());

    s = db->Put("dead", "x");
    assert(s.ok());
    s = db->TEST_FlushMemTable();
    assert(s.ok());
    s = db->Delete("dead");
    assert(s.ok());
    s = db->TEST_FlushMemTable();
    assert(s.ok());

    s = db->CompactManually();
    assert(s.ok());

    std::string value;
    s = db->Get("dead", &value);
    assert(s.IsNotFound());

    // reopen 后依然 NotFound(若产生了空 range L1 文件,这里可能行为异常)
    db.reset();
    s = KVDB::Open(options, &db);
    assert(s.ok());
    value.clear();
    s = db->Get("dead", &value);
    assert(s.IsNotFound());

    std::cout << "  PASS: compaction with all tombstones" << std::endl;
}

// 回归测试:空 memtable 调 flush 不应产出 SSTable
// 修复前 TEST_FlushMemTable 用 ApproximateMemoryUsage() > 0 判空,而该值含
// head 节点开销、恒 > 0,于是空表也会落出一个 smallest/largest 为空串的文件;
// 之后 compaction 求 L0 范围得到 ["",""],与所有 L1 文件"重叠" -> 每次全量重写 L1。
void TestEmptyFlushProducesNoFile() {
    std::cout << "=== TestEmptyFlushProducesNoFile ===" << std::endl;
    CleanUp();

    KVDB::Options options;
    options.dbname = kTestDir;

    std::unique_ptr<KVDB> db;
    Status s = KVDB::Open(options, &db);
    assert(s.ok());

    s = db->Put("k", "v");
    assert(s.ok());
    s = db->TEST_FlushMemTable();
    assert(s.ok());
    assert(db->TEST_NumLevelFiles(0) == 1);

    // memtable 已经空了,再 flush 两次都不应产生新文件
    s = db->TEST_FlushMemTable();
    assert(s.ok());
    s = db->TEST_FlushMemTable();
    assert(s.ok());
    db->TEST_WaitForBackground();
    assert(db->TEST_NumLevelFiles(0) == 1);

    std::cout << "  PASS: empty flush writes no SSTable" << std::endl;
}

int main() {
    std::cout << "KVDB Tests Starting..." << std::endl;

    TestBasicPutGet();
    TestDelete();
    TestFlushAndReadSSTable();
    TestAutoFlush();
    TestRecover();
    TestCompactManually();
    TestDeleteAfterFlush();
    TestCompactionDeduplication();
    TestCompactionCrossFlushOverwrite();
    TestCompactionAllTombstones();
    TestEmptyFlushProducesNoFile();

    CleanUp();
    std::cout << "\nAll tests passed!" << std::endl;
    return 0;
}