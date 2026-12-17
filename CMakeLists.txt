cmake_minimum_required(VERSION 3.26)
project(vgi-kdb-files VERSION 0.4.1 LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

include(FetchContent)
# Use the released C++ SDK. FETCHCONTENT_SOURCE_DIR_* can point at local clones.
FetchContent_Declare(rpc
    GIT_REPOSITORY https://github.com/Query-farm/vgi-rpc-cpp.git
    GIT_TAG 044c5e6ce47f37a292255e0aec945e295e66fabd
    SOURCE_SUBDIR skip) # the SDK adds this subdirectory itself
FetchContent_Declare(sdk
    GIT_REPOSITORY https://github.com/Query-farm/vgi-cpp.git
    GIT_TAG e7900fc10aea2b3e4775c5822c053c683760a008
    SOURCE_SUBDIR skip)
FetchContent_MakeAvailable(rpc sdk)
set(VGI_RPC_SOURCE_DIR "${rpc_SOURCE_DIR}" CACHE PATH "VGI RPC source")
find_package(Arrow CONFIG REQUIRED)
find_package(ArrowCompute CONFIG REQUIRED)
find_package(ZLIB REQUIRED)
find_package(zstd CONFIG REQUIRED)
find_package(lz4 CONFIG REQUIRED)
find_package(Snappy CONFIG REQUIRED)
# vgi-cpp 0.17.2 can select the write sink during COPY FROM for a shared
# format and only offers a materialized reader. Patch a private build copy so
# even local SDK checkouts remain untouched. Drop with upstream streaming support.
set(patch_file "${CMAKE_CURRENT_SOURCE_DIR}/cmake/vgi-copy-from.patch")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${patch_file}")
set(patched_sdk "${sdk_BINARY_DIR}/source")
set(sdk_stage "${sdk_BINARY_DIR}/staging")
file(REMOVE_RECURSE "${sdk_stage}")
foreach(item CMakeLists.txt assets include src example-worker tests)
    file(COPY "${sdk_SOURCE_DIR}/${item}" DESTINATION "${sdk_stage}")
endforeach()
execute_process(COMMAND patch -s -p1 -i "${patch_file}" WORKING_DIRECTORY "${sdk_stage}"
                COMMAND_ERROR_IS_FATAL ANY)
execute_process(COMMAND "${CMAKE_COMMAND}" -E copy_directory_if_different "${sdk_stage}" "${patched_sdk}"
                COMMAND_ERROR_IS_FATAL ANY)
add_subdirectory("${patched_sdk}" "${sdk_BINARY_DIR}" EXCLUDE_FROM_ALL)

add_library(kdb src/declarations.cpp src/files.cpp src/table.cpp src/values.cpp src/objects.cpp src/reader.cpp src/writer.cpp src/catalog.cpp)
target_include_directories(kdb PUBLIC src)
target_compile_options(kdb PRIVATE -Wall -Wextra)
if(TARGET Arrow::arrow_shared)
    target_link_libraries(kdb PUBLIC Arrow::arrow_shared)
else()
    target_link_libraries(kdb PUBLIC Arrow::arrow_static)
endif()
target_link_libraries(kdb PRIVATE ZLIB::ZLIB zstd::libzstd LZ4::lz4 Snappy::snappy)
add_library(kdb-plan src/scan_plan.cpp)
target_include_directories(kdb-plan SYSTEM PRIVATE "${patched_sdk}/src")
target_link_libraries(kdb-plan PUBLIC kdb vgi::vgi)
target_compile_options(kdb-plan PRIVATE -Wall -Wextra)

add_executable(${PROJECT_NAME} src/main.cpp src/service.cpp src/discovery.cpp)
# The same small native files back the SQL examples in the build and in every archive.
add_custom_command(OUTPUT samples/.generated
    COMMAND python3 "${CMAKE_CURRENT_SOURCE_DIR}/tests/fixtures.py" --samples
    COMMAND "${CMAKE_COMMAND}" -E touch samples/.generated
    DEPENDS tests/fixtures.py VERBATIM)
add_custom_target(kdb-samples DEPENDS samples/.generated)
add_dependencies(${PROJECT_NAME} kdb-samples)
target_compile_definitions(${PROJECT_NAME} PRIVATE KDB_WORKER_VERSION="${PROJECT_VERSION}")
# Access the pinned SDK dispatcher for the VGI catalog DDL and transaction hooks.
target_include_directories(${PROJECT_NAME} SYSTEM PRIVATE "${patched_sdk}/src")
target_link_libraries(${PROJECT_NAME} PRIVATE kdb-plan)
target_compile_options(${PROJECT_NAME} PRIVATE -Wall -Wextra)

include(CTest)
if(BUILD_TESTING)
    find_package(Catch2 3 CONFIG REQUIRED)
    add_executable(kdb-tests tests/test.cpp)
    target_link_libraries(kdb-tests PRIVATE kdb Catch2::Catch2WithMain)
    add_test(NAME kdb-tests COMMAND kdb-tests)
    add_executable(kdb-plan-tests tests/scan_plan.cpp)
    target_include_directories(kdb-plan-tests SYSTEM PRIVATE "${patched_sdk}/src")
    target_link_libraries(kdb-plan-tests PRIVATE kdb-plan Catch2::Catch2WithMain)
    add_test(NAME kdb-plan-tests COMMAND kdb-plan-tests)
endif()
