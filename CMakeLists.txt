cmake_minimum_required(VERSION 3.10)
project(FixProject)

set(CMAKE_CXX_STANDARD 11)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

set(CMAKE_CXX_FLAGS_DEBUG "-O0 -g -Wall")
set(CMAKE_CXX_FLAGS_RELEASE "-O3 -DNDEBUG")

add_compile_options(-Wno-deprecated)

add_subdirectory(client)
add_subdirectory(server)

# target_compile_definitions(client PRIVATE $<$<CONFIG:Debug>:DEBUG>)
# target_compile_definitions(server PRIVATE $<$<CONFIG:Debug>:DEBUG>)