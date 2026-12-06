cmake_minimum_required(VERSION 3.10)
project(cpp-service-infra)
find_package(Threads REQUIRED)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

include_directories(
    ${PROJECT_SOURCE_DIR}
    ${PROJECT_SOURCE_DIR}/include
    ${PROJECT_SOURCE_DIR}/src
)

set(COMMON_SRC
    src/Connection.cpp
    src/ConnectionGuard.cpp
    src/ConnectionPool.cpp
    src/Cursor.cpp
    src/Epoll.cpp
    src/Donequeue.cpp
    src/Logger.cpp
    src/ThreadPool.cpp
    src/Trace.cpp
    src/Message.cpp
    src/net/Connection.cpp
    src/Commit_log.cpp
    src/mq/io/File_io.cpp
)

set(EXECUTABLE_OUTPUT_PATH ${PROJECT_SOURCE_DIR}/bin)
add_executable(server 9.2main.cpp ${COMMON_SRC})
find_package(SQLite3 REQUIRED)
find_package(ZLIB REQUIRED)
target_link_libraries(server PRIVATE SQLite::SQLite3 ZLIB::ZLIB)

add_executable(message_test test/message_test.cpp src/Message.cpp)

add_executable(test_client src/test_client.cpp src/Message.cpp)

add_executable(bench_client src/bench_client.cpp src/Message.cpp)

add_executable(commit_test test/commit_test.cpp src/Commit_log.cpp src/mq/io/File_io.cpp)
target_link_libraries(commit_test PRIVATE ZLIB::ZLIB)

add_executable(segment_test test/segment_test.cpp src/Segment.cpp src/mq/io/File_io.cpp)
target_link_libraries(segment_test PRIVATE ZLIB::ZLIB)

add_executable(segment_recovery_test test/segment_recovery_test.cpp src/Segment_recovery.cpp src/Segment.cpp src/mq/io/File_io.cpp)
target_link_libraries(segment_recovery_test PRIVATE ZLIB::ZLIB)

add_executable(file_io_test test/file_io_test.cpp src/mq/io/File_io.cpp src/Segment.cpp src/Segment_recovery.cpp src/Commit_log.cpp)
target_link_libraries(file_io_test PRIVATE ZLIB::ZLIB)

add_executable(partition_log_test test/partition_log_test.cpp
               src/mq/log/Partition_log.cpp src/mq/io/File_io.cpp
               src/Segment.cpp src/Commit_log.cpp)
target_link_libraries(partition_log_test PRIVATE Threads::Threads ZLIB::ZLIB)

add_executable(peer_sender_test test/peer_sender_test.cpp
               src/mq/raft/peer_sender.cpp src/Message.cpp)
target_link_libraries(peer_sender_test PRIVATE Threads::Threads)

add_executable(inbox_test test/inbox_test.cpp
               src/mq/raft/raft_inbox.cpp src/Message.cpp)
target_link_libraries(inbox_test PRIVATE Threads::Threads)

add_executable(inbox_epoll_test test/inbox_epoll_test.cpp
               src/mq/raft/raft_handler.cpp
               src/mq/raft/raft_inbox.cpp
               src/Message.cpp
               src/Epoll.cpp
               src/Donequeue.cpp
               src/ThreadPool.cpp
               src/Logger.cpp
               src/Trace.cpp
               src/net/Connection.cpp)
target_link_libraries(inbox_epoll_test PRIVATE Threads::Threads)

add_executable(raft_codec_test test/raft_codec_test.cpp src/Message.cpp)

add_executable(ping_three_process_test test/ping_three_process_test.cpp
               src/mq/raft/raft_handler.cpp
               src/mq/raft/raft_inbox.cpp
               src/mq/raft/peer_sender.cpp
               src/Message.cpp
               src/Epoll.cpp
               src/Donequeue.cpp
               src/ThreadPool.cpp
               src/Logger.cpp
               src/Trace.cpp
               src/net/Connection.cpp)
target_link_libraries(ping_three_process_test PRIVATE Threads::Threads)
set(CMAKE_CXX_STANDARD 17)
add_executable(raft_node
    main.cpp
    src/mq/raft/Raftnode.cpp
    src/mq/raft/raft_inbox.cpp
    src/mq/raft/raft_transport.cpp
    src/mq/raft/peer_sender.cpp
    src/Message.cpp
    src/Epoll.cpp
    src/Donequeue.cpp
    src/ThreadPool.cpp
    src/Logger.cpp
    src/Trace.cpp
    src/net/Connection.cpp
    src/mq/io/File_io.cpp)
target_link_libraries(raft_node PRIVATE Threads::Threads)

add_executable(raft_router
    main_router.cpp
    src/mq/raft/raft_router.cpp
    src/mq/raft/peer_sender.cpp
    src/Message.cpp
    src/Epoll.cpp
    src/Donequeue.cpp
    src/ThreadPool.cpp
    src/Logger.cpp
    src/Trace.cpp
    src/net/Connection.cpp)
target_link_libraries(raft_router PRIVATE Threads::Threads)