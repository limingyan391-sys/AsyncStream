cmake_minimum_required(VERSION 3.15)
project(AsyncStream VERSION 1.0.0 LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wall -Wextra -Wno-unused-parameter")
include_directories(${CMAKE_SOURCE_DIR}/include)
add_library(asyncstream_core STATIC
    src/core/ring_buffer.cpp
    src/core/executor.cpp
    src/core/pipeline.cpp
    src/operator/source.cpp
    src/operator/flat_map_op.cpp
    src/operator/map_op.cpp
    src/operator/filter_op.cpp
    src/operator/window_op.cpp
    src/operator/sink.cpp
)
add_executable(test_all tests/test_all.cpp)
target_link_libraries(test_all asyncstream_core)
add_executable(word_count examples/word_count.cpp)
target_link_libraries(word_count asyncstream_core)
add_executable(sensor_avg examples/sensor_avg.cpp)
target_link_libraries(sensor_avg asyncstream_core)
