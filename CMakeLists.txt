cmake_minimum_required(VERSION 3.25)
project(market_stats CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE RelWithDebInfo CACHE STRING "" FORCE)
endif()

set(THIRD_PARTY ${CMAKE_CURRENT_SOURCE_DIR}/third_party)

# ---------------------------------------------------------------------------
# Vendored header-only dependencies (checked into third_party/, no download)
# ---------------------------------------------------------------------------
add_library(vendor_json INTERFACE)
target_include_directories(vendor_json INTERFACE ${THIRD_PARTY})

add_library(vendor_concurrentqueue INTERFACE)
target_include_directories(vendor_concurrentqueue INTERFACE ${THIRD_PARTY}/concurrentqueue)

add_library(vendor_catch2 INTERFACE)
target_include_directories(vendor_catch2 INTERFACE ${THIRD_PARTY}/catch2)

# simdjson ships as an amalgamated .h/.cpp pair; compile it once into its own lib.
add_library(vendor_simdjson STATIC ${THIRD_PARTY}/simdjson/simdjson.cpp)
target_include_directories(vendor_simdjson PUBLIC ${THIRD_PARTY}/simdjson)
set_target_properties(vendor_simdjson PROPERTIES CXX_STANDARD 20 POSITION_INDEPENDENT_CODE ON)

# ---------------------------------------------------------------------------
# Boost (Asio + Beast). Header-only usage, so nothing of Boost gets compiled --
# BOOST_INCLUDE_LIBRARIES keeps CMake from configuring all ~160 Boost libraries,
# which is the difference between a 30-second and a 10-minute configure.
# ---------------------------------------------------------------------------
include(FetchContent)
set(BOOST_INCLUDE_LIBRARIES asio beast system)
set(BOOST_ENABLE_CMAKE ON)
# BOOST_ARCHIVE_URL can be pointed at a local file:// copy to avoid re-downloading
# ~100MB on a fresh build directory.
set(BOOST_ARCHIVE_URL
    "https://github.com/boostorg/boost/releases/download/boost-1.89.0/boost-1.89.0-cmake.tar.xz"
    CACHE STRING "Where to fetch the Boost release archive from")

FetchContent_Declare(
    Boost
    URL ${BOOST_ARCHIVE_URL}
    URL_HASH SHA256=67acec02d0d118b5de9eb441f5fb707b3a1cdd884be00ca24b9a73c995511f74
    DOWNLOAD_EXTRACT_TIMESTAMP ON
)
FetchContent_MakeAvailable(Boost)

# CMake installed via pip does not know about the MSYS2/MinGW sysroot, so a
# stock find_package(OpenSSL) fails even though OpenSSL is sitting right next to
# the compiler. Derive the prefix from the compiler path (<prefix>/bin/g++.exe)
# rather than hardcoding C:/msys64, so this still works if MSYS2 lives elsewhere.
if(NOT DEFINED OPENSSL_ROOT_DIR AND MINGW)
    get_filename_component(_tc_bin ${CMAKE_CXX_COMPILER} DIRECTORY)
    get_filename_component(_tc_prefix ${_tc_bin} DIRECTORY)
    if(EXISTS "${_tc_prefix}/include/openssl/ssl.h")
        set(OPENSSL_ROOT_DIR "${_tc_prefix}")
        list(APPEND CMAKE_PREFIX_PATH "${_tc_prefix}")
        message(STATUS "Using toolchain sysroot for OpenSSL: ${_tc_prefix}")
    endif()
endif()

find_package(OpenSSL REQUIRED)
find_package(Threads REQUIRED)

# ---------------------------------------------------------------------------
# mdt_core -- everything except main()
# ---------------------------------------------------------------------------
add_library(mdt_core STATIC
    src/ingestion/coinbase_adapter.cpp
    src/ingestion/binance_adapter.cpp
    src/ingestion/ws_client.cpp
    src/stats/worker_pool.cpp
    src/stats/snapshotter.cpp
    src/net/ws_server.cpp
)
target_include_directories(mdt_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(mdt_core
    PUBLIC
        vendor_json
        vendor_concurrentqueue
        vendor_simdjson
        Boost::asio
        Boost::beast
        Boost::system
        OpenSSL::SSL
        OpenSSL::Crypto
        Threads::Threads
)

if(WIN32)
    # Boost.Asio on Windows needs the socket libraries and a modern target version.
    target_compile_definitions(mdt_core PUBLIC _WIN32_WINNT=0x0A00 WIN32_LEAN_AND_MEAN NOMINMAX)
    # crypt32: ws_client reads root CAs from the Windows "ROOT" certificate
    # store, because OpenSSL's default verify paths are empty on this platform.
    target_link_libraries(mdt_core PUBLIC ws2_32 mswsock bcrypt crypt32)
endif()

if(MSVC)
    target_compile_options(mdt_core PRIVATE /W4)
else()
    target_compile_options(mdt_core PRIVATE -Wall -Wextra -Wpedantic)
endif()

# ---------------------------------------------------------------------------
# Executable
# ---------------------------------------------------------------------------
add_executable(market_stats src/main.cpp)
target_link_libraries(market_stats PRIVATE mdt_core)

# Copy the frontend next to the binary so the server can serve it from a relative path.
add_custom_command(TARGET market_stats POST_BUILD
    COMMAND ${CMAKE_COMMAND} -E copy_directory
            ${CMAKE_CURRENT_SOURCE_DIR}/frontend
            $<TARGET_FILE_DIR:market_stats>/frontend
    COMMENT "Staging frontend/"
)

enable_testing()
add_subdirectory(tests)
