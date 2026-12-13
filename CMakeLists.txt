cmake_minimum_required(VERSION 3.16)
project(kvstore VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# ── Compiler warnings ────────────────────────────────────────
if(MSVC)
    add_compile_options(/W4)
else()
    add_compile_options(-Wall -Wextra -Wpedantic)
endif()

find_package(Threads REQUIRED)

# ── Core library ─────────────────────────────────────────────
add_library(kvstore_lib STATIC
    src/storage.cpp
    src/thread_pool.cpp
    src/protocol.cpp
    src/server.cpp
    src/utils.cpp
)
target_include_directories(kvstore_lib PUBLIC include)
target_link_libraries(kvstore_lib PUBLIC Threads::Threads)

if(WIN32)
    target_link_libraries(kvstore_lib PUBLIC ws2_32)
endif()

# ── Server executable ────────────────────────────────────────
add_executable(kvstore-server src/main.cpp)
target_link_libraries(kvstore-server PRIVATE kvstore_lib)

# ── CLI client ────────────────────────────────────────────────
add_executable(kvstore-cli examples/simple_client.cpp)
target_include_directories(kvstore-cli PRIVATE include)
target_link_libraries(kvstore-cli PRIVATE Threads::Threads)
if(WIN32)
    target_link_libraries(kvstore-cli PRIVATE ws2_32)
endif()

# ── Tests ─────────────────────────────────────────────────────
enable_testing()
add_executable(kvstore-tests tests/test_storage.cpp)
target_link_libraries(kvstore-tests PRIVATE kvstore_lib)
add_test(NAME unit_tests COMMAND kvstore-tests)

# ── Benchmark ─────────────────────────────────────────────────
add_executable(kvstore-bench bench/benchmark.cpp)
target_link_libraries(kvstore-bench PRIVATE kvstore_lib)
