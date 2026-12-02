cmake_minimum_required(VERSION 3.16)
project(raftkv CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

option(RAFTKV_SANITIZE "Build with AddressSanitizer + UndefinedBehaviorSanitizer" OFF)
option(RAFTKV_TSAN "Build with ThreadSanitizer" OFF)

find_package(Threads REQUIRED)

add_library(raftkv_core
  src/common/net.cpp
  src/raft/message.cpp
  src/raft/log_store.cpp
  src/raft/raft_node.cpp
  src/raft/tcp_transport.cpp
  src/kv/resp.cpp
  src/kv/kv_state_machine.cpp
  src/kv/kv_server.cpp
  src/kv/resp_client.cpp
)
target_include_directories(raftkv_core PUBLIC src)
target_link_libraries(raftkv_core PUBLIC Threads::Threads)
if(WIN32)
  target_link_libraries(raftkv_core PUBLIC ws2_32)
endif()
if(MSVC)
  target_compile_options(raftkv_core PUBLIC /W4 /permissive-)
else()
  target_compile_options(raftkv_core PUBLIC -Wall -Wextra -Wpedantic)
endif()
if(RAFTKV_SANITIZE)
  target_compile_options(raftkv_core PUBLIC -fsanitize=address,undefined -fno-omit-frame-pointer)
  target_link_options(raftkv_core PUBLIC -fsanitize=address,undefined)
endif()
if(RAFTKV_TSAN)
  target_compile_options(raftkv_core PUBLIC -fsanitize=thread)
  target_link_options(raftkv_core PUBLIC -fsanitize=thread)
endif()

add_executable(kvserver tools/kvserver_main.cpp)
target_link_libraries(kvserver PRIVATE raftkv_core)

add_executable(kvbench tools/kvbench.cpp)
target_link_libraries(kvbench PRIVATE raftkv_core)

add_executable(kvcli tools/kvcli.cpp)
target_link_libraries(kvcli PRIVATE raftkv_core)

add_executable(raftkv_tests
  tests/test_main.cpp
  tests/test_unit.cpp
  tests/test_raft.cpp
  tests/test_integration.cpp
)
target_include_directories(raftkv_tests PRIVATE tests)
target_link_libraries(raftkv_tests PRIVATE raftkv_core)

enable_testing()
add_test(NAME raftkv_tests COMMAND raftkv_tests)
