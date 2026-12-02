cmake_minimum_required(VERSION 3.20)
project(resr_script_cpp VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

option(RESR_BUILD_EXAMPLES "Build the RESR example programs" ON)
option(RESR_FETCH_DEPS "Download dependencies that are not installed (needs network)" ON)

include(FetchContent)
find_package(Threads REQUIRED)

# --- msgpack-c (msgpack-cxx, header-only) -------------------------------------------
find_package(msgpack-cxx CONFIG QUIET)
if(NOT TARGET msgpack-cxx)
  if(NOT RESR_FETCH_DEPS)
    message(FATAL_ERROR "msgpack-cxx not found (install libmsgpack-cxx-dev or enable RESR_FETCH_DEPS)")
  endif()
  message(STATUS "msgpack-cxx not found; fetching")
  set(MSGPACK_USE_BOOST OFF CACHE BOOL "" FORCE)
  set(MSGPACK_BUILD_DOCS OFF CACHE BOOL "" FORCE)
  FetchContent_Declare(msgpack-cxx
    URL https://github.com/msgpack/msgpack-c/releases/download/cpp-6.1.1/msgpack-cxx-6.1.1.tar.gz)
  FetchContent_MakeAvailable(msgpack-cxx)
endif()

# --- redis-plus-plus (and hiredis) ----------------------------------------------------
find_package(redis++ CONFIG QUIET)
if(TARGET redis++::redis++)
  set(RESR_REDISPP_TARGET redis++::redis++)
elseif(TARGET redis++::redis++_static)
  set(RESR_REDISPP_TARGET redis++::redis++_static)
else()
  if(NOT RESR_FETCH_DEPS)
    message(FATAL_ERROR "redis-plus-plus not found (install it or enable RESR_FETCH_DEPS)")
  endif()
  message(STATUS "redis-plus-plus not found; fetching (requires hiredis: libhiredis-dev)")
  set(REDIS_PLUS_PLUS_BUILD_TEST OFF CACHE BOOL "" FORCE)
  set(REDIS_PLUS_PLUS_BUILD_SHARED OFF CACHE BOOL "" FORCE)
  set(REDIS_PLUS_PLUS_CXX_STANDARD 17 CACHE STRING "" FORCE)
  FetchContent_Declare(redis_plus_plus
    URL https://github.com/sewenew/redis-plus-plus/archive/refs/tags/1.3.13.tar.gz)
  FetchContent_MakeAvailable(redis_plus_plus)
  set(RESR_REDISPP_TARGET redis++_static)
endif()

# --- RESR-Script-cpp (header-only) --------------------------------------------------
add_library(resr INTERFACE)
add_library(resr::resr ALIAS resr)
target_include_directories(resr INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(resr INTERFACE ${RESR_REDISPP_TARGET} msgpack-cxx Threads::Threads)
target_compile_definitions(resr INTERFACE MSGPACK_NO_BOOST)

if(RESR_BUILD_EXAMPLES)
  add_executable(diamond_test examples/diamond_test.cpp)
  target_link_libraries(diamond_test PRIVATE resr::resr)
endif()
