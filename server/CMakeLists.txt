cmake_minimum_required(VERSION 3.10)
project(server)

set(CMAKE_CXX_STANDARD 14)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_executable(server src/server.cpp)

target_link_libraries(server quickfix pthread)

target_compile_definitions(server PRIVATE $<$<CONFIG:Debug>:DEBUG>)