
cmake_minimum_required(VERSION 3.16)

project(edge_collector LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(SQLite3 REQUIRED)
find_package(Threads REQUIRED)

# 网络层 / 协议层源码（V2.1 Reactor）
set(NET_SOURCES
    src/net/Buffer.cpp
    src/net/Channel.cpp
    src/net/EpollPoller.cpp
    src/net/EventLoop.cpp
    src/net/Acceptor.cpp
    src/net/TcpConnection.cpp
    src/net/TcpServer.cpp
)

# 设备模拟器（保持不变）
add_executable(device_sim
    src/device_sim.cpp
)
target_include_directories(device_sim PRIVATE include)

# 网关（V2.2：Reactor + DatabaseWriter 异步写库）
add_executable(gateway
    src/gateway.cpp
    src/local_store.cpp
    src/storage/DatabaseWriter.cpp
    ${NET_SOURCES}
)
target_include_directories(gateway PRIVATE include)
target_link_libraries(gateway PRIVATE
    SQLite::SQLite3
    Threads::Threads
)

# 中心服务（保持不变）
add_executable(center
    src/center.cpp
)
target_include_directories(center PRIVATE include)
target_link_libraries(center PRIVATE
    SQLite::SQLite3
    Threads::Threads
)
