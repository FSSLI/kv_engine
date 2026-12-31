cmake_minimum_required(VERSION 3.16)
project(kv_engine VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 14)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# 编译优化选项
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

set(CMAKE_CXX_FLAGS_DEBUG "-g -O0 -DKV_DEBUG")
set(CMAKE_CXX_FLAGS_RELEASE "-O2 -DNDEBUG")

option(KV_DEBUG "Enable debug logging" OFF)
if(KV_DEBUG)
    add_definitions(-DKV_DEBUG)
endif()

# 消毒器:cmake -DKV_SANITIZE=address|thread|undefined
# TSan 是抓并发问题的主力(缓存漏锁这类 race 只有它能稳定复现)
set(KV_SANITIZE "" CACHE STRING "Sanitizer: address / thread / undefined (empty = off)")
if(KV_SANITIZE)
    message(STATUS "kv_engine: sanitizer = ${KV_SANITIZE}")
    add_compile_options(-fsanitize=${KV_SANITIZE} -fno-omit-frame-pointer -g)
    add_link_options(-fsanitize=${KV_SANITIZE})
endif()

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    add_compile_options(-Wall -Wextra)
endif()

find_package(Threads REQUIRED)

# 引擎本体只编一次,所有测试与 bench 链接同一个静态库。
# (修复前每个测试各列一遍源文件,同一批代码编了 6 遍)
add_library(kv_engine STATIC
    src/memtable.cc
    src/write_batch.cc
    src/wal.cc
    src/sstable.cc
    src/lru_cache.cc
    src/bloom_filter.cc
    src/version_set.cc
    src/merging_iterator.cc
    src/kv_db.cc
)
target_include_directories(kv_engine PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(kv_engine PUBLIC Threads::Threads)

enable_testing()

# 每个测试:tests/<target>.cc + 链接 kv_engine,ctest 名字保持 xxx_test
function(kv_add_test target)
    add_executable(${target} tests/${target}.cc)
    target_link_libraries(${target} PRIVATE kv_engine)
    string(REPLACE "test_" "" short_name "${target}")
    add_test(NAME "${short_name}_test" COMMAND ${target})
    set_tests_properties("${short_name}_test" PROPERTIES TIMEOUT 600)
endfunction()

kv_add_test(test_skiplist)
kv_add_test(test_write_batch)
kv_add_test(test_wal)
kv_add_test(test_sstable)
kv_add_test(test_version_set)
kv_add_test(test_kv_db)
kv_add_test(test_lru_cache)
kv_add_test(test_merging_iterator)
kv_add_test(test_async_flush)
kv_add_test(test_auto_compact)
kv_add_test(test_bloom_filter)
kv_add_test(test_snapshot)
kv_add_test(test_multi_level_compaction)

# Week 4 任务②:基准测试(必须用 Release 构建跑,数字才有意义)
add_executable(bench_kv bench/bench_kv.cc)
target_link_libraries(bench_kv PRIVATE kv_engine)
