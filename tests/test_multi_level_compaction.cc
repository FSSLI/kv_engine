// 多级 Compaction 验收测试: L0 -> L1 -> ... -> L6
// 覆盖:级联触发、输出按 user_key 切分、快照隔离、tombstone 不复活、
//       并发读一致性、重开恢复与 manifest 不变式。
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <iostream>
#include <string>
#include <thread>
#include <vector>
#include <atomic>
#include <unistd.h>
#include "kv_db.h"

using namespace kv;

static std::string TestDir(const std::string& tag) {
    return "/tmp/kv_multilevel_" +
           std::to_string(static_cast<long long>(::getpid())) + "_" + tag;
}

static void CleanUp(const std::string& dir) {
    std::string cmd = "rm -rf " + dir;
    int ret = std::system(cmd.c_str());
    (void)ret;
}

static int CountSstFiles(const std::string& dir) {
    DIR* d = opendir(dir.c_str());
    if (!d) return 0;
    int count = 0;
    struct dirent* e;
    while ((e = readdir(d)) != nullptr) {
        size_t len = strlen(e->d_name);
        if (len > 4 && strcmp(e->d_name + len - 4, ".sst") == 0) ++count;
    }
    closedir(d);
    return count;
}

static std::string MakeKey(int i) {
    char buf[32];
    snprintf(buf, sizeof(buf), "key%06d", i);
    return buf;
}

static std::string MakeValue(int i, size_t size = 64) {
    char prefix[32];
    snprintf(prefix, sizeof(prefix), "value%06d-", i);
    return std::string(prefix) +
           std::string(size > strlen(prefix) ? size - strlen(prefix) : 0, 'x');
}

static KVDB::Options TestOptions(const std::string& dir,
                                 size_t level_size_base = 1024,
                                 size_t max_file_size = 512) {
    KVDB::Options opt;
    opt.dbname = dir;
    opt.write_buffer_size = 1024;
    opt.level_size_base = level_size_base;
    opt.max_file_size = max_file_size;
    return opt;
}

struct LevelSummary {
    int files[VersionSet::kMaxLevel] = {0};
    uint64_t bytes[VersionSet::kMaxLevel] = {0};
};

static LevelSummary Summarize(KVDB* db) {
    LevelSummary out;
    for (int l = 0; l < VersionSet::kMaxLevel; ++l) {
        auto files = db->TEST_LevelFiles(l);
        out.files[l] = static_cast<int>(files.size());
        out.bytes[l] = db->TEST_LevelBytes(l);
    }
    return out;
}

// 核心不变式:盘上无孤儿 SSTable;L1+ 各层按 user_key 升序且严格不重叠
static void AssertInvariants(KVDB* db, const std::string& dir) {
    int in_levels = 0;
    for (int l = 0; l < VersionSet::kMaxLevel; ++l) {
        auto files = db->TEST_LevelFiles(l);
        in_levels += static_cast<int>(files.size());
        for (const auto& m : files) {
            assert(m.file_size > 0);
            assert(!m.smallest.empty());
            assert(m.smallest <= m.largest);
        }
        if (l >= 1) {
            for (size_t i = 1; i < files.size(); ++i) {
                if (!(files[i - 1].largest < files[i].smallest)) {
                    fprintf(stderr, "L%d overlap: [%s,%s] vs [%s,%s]\n", l,
                            files[i - 1].smallest.c_str(), files[i - 1].largest.c_str(),
                            files[i].smallest.c_str(), files[i].largest.c_str());
                }
                assert(files[i - 1].largest < files[i].smallest);
            }
        }
    }
    assert(CountSstFiles(dir) == in_levels);
}

// 返回包含 key 的最深层序号(-1 = 没有任何层覆盖)
static int DeepestLevelContaining(KVDB* db, const std::string& key) {
    for (int l = VersionSet::kMaxLevel - 1; l >= 0; --l) {
        for (const auto& m : db->TEST_LevelFiles(l)) {
            if (key >= m.smallest && key <= m.largest) return l;
        }
    }
    return -1;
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

// 1. 写足够多数据 → L0→L1→L2→L3 逐级下沉,层容量受控,重开后不变
void TestCascadeToDeepLevels() {
    std::cout << "=== TestCascadeToDeepLevels ===" << std::endl;
    const std::string dir = TestDir("cascade");
    CleanUp(dir);

    const size_t kBase = 1024;  // L1=1KB, L2=10KB, L3=100KB
    {
        std::unique_ptr<KVDB> db;
        assert(KVDB::Open(TestOptions(dir, kBase, 512), &db).ok());

        const int kNumKeys = 600;  // ~50KB,足以推动数据到 L3
        for (int i = 0; i < kNumKeys; ++i) {
            assert(db->Put(MakeKey(i), MakeValue(i)).ok());
        }
        assert(db->TEST_WaitForBackground().ok());

        LevelSummary sum = Summarize(db.get());
        std::cout << "  files: L0=" << sum.files[0] << " L1=" << sum.files[1]
                  << " L2=" << sum.files[2] << " L3=" << sum.files[3] << std::endl;
        assert(sum.files[2] >= 1);
        assert(sum.files[3] >= 1);
        // 后台空闲时所有非底层都不超阈值
        assert(sum.bytes[1] <= kBase);
        assert(sum.bytes[2] <= kBase * 10);
        AssertInvariants(db.get(), dir);

        for (int i = 0; i < kNumKeys; ++i) {
            std::string val;
            Status s = db->Get(MakeKey(i), &val);
            assert(s.ok() && val == MakeValue(i));
        }
    }

    // 重开:manifest 恢复全部层级,数据完整
    {
        std::unique_ptr<KVDB> db;
        assert(KVDB::Open(TestOptions(dir, kBase, 512), &db).ok());
        AssertInvariants(db.get(), dir);
        for (int i = 0; i < 600; ++i) {
            std::string val;
            assert(db->Get(MakeKey(i), &val).ok() && val == MakeValue(i));
        }
    }
    CleanUp(dir);
    std::cout << "  PASS: cascaded L0->L3 and survived reopen" << std::endl;
}

// 2. 输出按 max_file_size 在 user_key 边界切分,层内严格不重叠
void TestOutputSplitting() {
    std::cout << "=== TestOutputSplitting ===" << std::endl;
    const std::string dir = TestDir("split");
    CleanUp(dir);

    {
        std::unique_ptr<KVDB> db;
        assert(KVDB::Open(TestOptions(dir, 512, 256), &db).ok());

        for (int i = 0; i < 300; ++i) {
            assert(db->Put(MakeKey(i), MakeValue(i)).ok());
        }
        assert(db->TEST_WaitForBackground().ok());

        auto l2 = db->TEST_LevelFiles(2);
        auto l1 = db->TEST_LevelFiles(1);
        std::cout << "  files: L1=" << l1.size() << " L2=" << l2.size() << std::endl;
        assert(l2.size() >= 2);  // 单个 L1->L2 归并产出了多个输出文件
        AssertInvariants(db.get(), dir);

        for (int i = 0; i < 300; ++i) {
            std::string val;
            Status s = db->Get(MakeKey(i), &val);
            assert(s.ok() && val == MakeValue(i));
        }
    }
    CleanUp(dir);
    std::cout << "  PASS: output split into disjoint SSTables" << std::endl;
}

// 3. 多级 Compaction 贯穿多层时,活跃快照仍看到各自版本
void TestSnapshotsAcrossMultiLevel() {
    std::cout << "=== TestSnapshotsAcrossMultiLevel ===" << std::endl;
    const std::string dir = TestDir("snap");
    CleanUp(dir);

    {
        std::unique_ptr<KVDB> db;
        assert(KVDB::Open(TestOptions(dir, 512, 256), &db).ok());

        assert(db->Put("k", "v1").ok());
        uint64_t s1 = db->GetSnapshot();
        assert(db->Put("k", "v2").ok());
        uint64_t s2 = db->GetSnapshot();
        assert(db->Put("k", "v3").ok());
        assert(db->Put("t", "old").ok());
        uint64_t s_del_before = db->GetSnapshot();
        assert(db->Delete("t").ok());
        uint64_t s_del_after = db->GetSnapshot();

        // 推动 k / t 的版本穿过 L0 -> L1 -> L2 -> L3
        for (int i = 0; i < 400; ++i) {
            assert(db->Put(MakeKey(i), MakeValue(i, 96)).ok());
        }
        assert(db->TEST_WaitForBackground().ok());
        assert(db->TEST_NumLevelFiles(3) >= 1);

        AssertGet(db.get(), "k", s1, "v1");
        AssertGet(db.get(), "k", s2, "v2");
        AssertGet(db.get(), "k", kMaxSequenceNumber, "v3");
        AssertGet(db.get(), "t", s_del_before, "old");
        AssertGet(db.get(), "t", s_del_after, "");
        AssertGet(db.get(), "t", kMaxSequenceNumber, "");

        // 释放快照后手动全量压实:旧版本应被回收,tombstone 在底层被丢弃
        db->ReleaseSnapshot(s1);
        db->ReleaseSnapshot(s2);
        db->ReleaseSnapshot(s_del_before);
        db->ReleaseSnapshot(s_del_after);
        assert(db->CompactManually().ok());
        AssertGet(db.get(), "k", kMaxSequenceNumber, "v3");
        AssertGet(db.get(), "t", kMaxSequenceNumber, "");
        AssertInvariants(db.get(), dir);
    }
    CleanUp(dir);
    std::cout << "  PASS: snapshots survive multi-level compaction" << std::endl;
}

// 4. 非最底层不得丢 tombstone:否则更深层旧值会"复活"
void TestTombstoneNotDroppedBeforeBottommost() {
    std::cout << "=== TestTombstoneNotDroppedBeforeBottommost ===" << std::endl;
    const std::string dir = TestDir("tombstone");
    CleanUp(dir);

    // L1=2KB, L2=20KB, L3=200KB:
    // 阶段1 把 "k"="old" 推进 L3;阶段2 只推 tombstone 到 L2,不触发 L2->L3,
    // 于是 "k" 的旧值仍在 L3。若 L1->L2 时丢了 tombstone,Get("k") 就会复活 "old"。
    {
        std::unique_ptr<KVDB> db;
        assert(KVDB::Open(TestOptions(dir, 2000, 4096), &db).ok());

        assert(db->Put("k", "old").ok());
        int pad = 0;
        while (DeepestLevelContaining(db.get(), "k") < 3 && pad < 2000) {
            for (int j = 0; j < 20; ++j, ++pad) {
                assert(db->Put(MakeKey(pad), MakeValue(pad, 96)).ok());
            }
            assert(db->TEST_WaitForBackground().ok());
        }
        assert(DeepestLevelContaining(db.get(), "k") == 3);
        std::string val;
        assert(db->Get("k", &val).ok() && val == "old");

        assert(db->Delete("k").ok());
        // 少量 pad 逼出 L0->L1 与 L1->L2,但不足以触发 L2->L3
        for (int j = 0; j < 40; ++j, ++pad) {
            assert(db->Put(MakeKey(pad), MakeValue(pad, 32)).ok());
        }
        assert(db->TEST_WaitForBackground().ok());
        assert(db->TEST_LevelBytes(2) <= 20000);

        // tombstone 必须在 L2 拦住 L3 的 "old"
        assert(db->Get("k", &val).IsNotFound());
        AssertInvariants(db.get(), dir);

        // 最终推到最底层后,tombstone 才允许被回收,依然 NotFound
        assert(db->CompactManually().ok());
        assert(db->Get("k", &val).IsNotFound());
        AssertInvariants(db.get(), dir);
    }
    CleanUp(dir);
    std::cout << "  PASS: tombstone retained above bottommost, no resurrection" << std::endl;
}

// 5. 多级级联期间并发读零错误
void TestConcurrentReadsDuringCascade() {
    std::cout << "=== TestConcurrentReadsDuringCascade ===" << std::endl;
    const std::string dir = TestDir("concurrent");
    CleanUp(dir);

    {
        std::unique_ptr<KVDB> db;
        assert(KVDB::Open(TestOptions(dir, 512, 256), &db).ok());

        const int kAnchors = 40;
        for (int i = 0; i < kAnchors; ++i) {
            assert(db->Put(MakeKey(i), MakeValue(i)).ok());
        }
        assert(db->TEST_FlushMemTable().ok());

        std::atomic<bool> stop{false};
        std::atomic<int> errors{0};
        auto reader = [&]() {
            std::string value;
            while (!stop.load()) {
                for (int i = 0; i < kAnchors && !stop.load(); ++i) {
                    Status s = db->Get(MakeKey(i), &value);
                    if (!s.ok() || value != MakeValue(i)) {
                        errors.fetch_add(1);
                    }
                }
            }
        };
        std::thread r1(reader), r2(reader);

        for (int i = 0; i < 600; ++i) {
            assert(db->Put("w" + MakeKey(i), MakeValue(i)).ok());
        }
        stop.store(true);
        r1.join();
        r2.join();

        assert(db->TEST_WaitForBackground().ok());
        assert(db->TEST_NumLevelFiles(3) >= 1);
        assert(errors.load() == 0);
        AssertInvariants(db.get(), dir);
    }
    CleanUp(dir);
    std::cout << "  PASS: concurrent reads clean during multi-level cascade" << std::endl;
}

// 6. CompactManually 把残余 L0 与所有超阈值层级压净
void TestManualCompactAllLevels() {
    std::cout << "=== TestManualCompactAllLevels ===" << std::endl;
    const std::string dir = TestDir("manual");
    CleanUp(dir);

    {
        std::unique_ptr<KVDB> db;
        assert(KVDB::Open(TestOptions(dir, 1024, 512), &db).ok());
        for (int i = 0; i < 200; ++i) {
            assert(db->Put(MakeKey(i), MakeValue(i)).ok());
        }
        assert(db->CompactManually().ok());
        assert(db->TEST_NumLevelFiles(0) == 0);
        assert(db->TEST_LevelBytes(1) <= 1024);
        assert(db->TEST_LevelBytes(2) <= 10240);
        AssertInvariants(db.get(), dir);
        for (int i = 0; i < 200; ++i) {
            std::string val;
            assert(db->Get(MakeKey(i), &val).ok() && val == MakeValue(i));
        }
    }
    CleanUp(dir);
    std::cout << "  PASS: CompactManually drains all levels" << std::endl;
}

int main() {
    TestCascadeToDeepLevels();
    TestOutputSplitting();
    TestSnapshotsAcrossMultiLevel();
    TestTombstoneNotDroppedBeforeBottommost();
    TestConcurrentReadsDuringCascade();
    TestManualCompactAllLevels();

    std::cout << "\nAll multi-level compaction tests passed." << std::endl;
    return 0;
}
