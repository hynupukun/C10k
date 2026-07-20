cmake_minimum_required(VERSION 3.16)
project(c10k_epoll LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 14)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_executable(epoll_echo_server
    src/epoll_echo_server.cpp
)
target_link_libraries(epoll_echo_server PRIVATE pthread)

add_executable(load_client
    src/load_client.cpp
)
target_link_libraries(load_client PRIVATE pthread)
