cmake_minimum_required(VERSION 3.14)
project(fast_processor LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Default to Release mode if no build type is specified
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

# Shared C++ core library (no Python/pybind11 dependency)
add_library(data_processor_core STATIC src/cpp/DataProcessor.cpp)
set_target_properties(data_processor_core PROPERTIES POSITION_INDEPENDENT_CODE ON)
target_include_directories(data_processor_core PUBLIC src/cpp)
target_compile_options(data_processor_core PRIVATE
    $<$<AND:$<CONFIG:Release>,$<CXX_COMPILER_ID:GNU,Clang,AppleClang>>:-O3>
    $<$<AND:$<CONFIG:Release>,$<CXX_COMPILER_ID:MSVC>>:/O2>
)

find_package(Python3 COMPONENTS Interpreter Development REQUIRED)

execute_process(
    COMMAND "${Python3_EXECUTABLE}" -c "import pybind11; print(pybind11.get_cmake_dir())"
    OUTPUT_VARIABLE pybind11_DIR
    OUTPUT_STRIP_TRAILING_WHITESPACE
)

find_package(pybind11 CONFIG REQUIRED HINTS "${pybind11_DIR}")

pybind11_add_module(fast_processor src/cpp/bindings.cpp)
target_link_libraries(fast_processor PRIVATE data_processor_core)

# Apply -O3 in Release mode for GCC/Clang/MinGW (and /O2 for MSVC)
target_compile_options(fast_processor PRIVATE
    $<$<AND:$<CONFIG:Release>,$<CXX_COMPILER_ID:GNU,Clang,AppleClang>>:-O3>
    $<$<AND:$<CONFIG:Release>,$<CXX_COMPILER_ID:MSVC>>:/O2>
)

set_target_properties(fast_processor PROPERTIES LIBRARY_OUTPUT_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}")

# GoogleTest C++ unit tests
option(BUILD_CPP_TESTS "Build C++ GoogleTest unit tests" ON)

if(BUILD_CPP_TESTS)
    include(FetchContent)
    FetchContent_Declare(
        googletest
        GIT_REPOSITORY https://github.com/google/googletest.git
        GIT_TAG v1.15.2
    )
    set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(googletest)

    enable_testing()
    include(GoogleTest)

    add_executable(test_data_processor tests/cpp/test_data_processor.cpp)
    target_link_libraries(test_data_processor PRIVATE
        data_processor_core
        GTest::gtest_main
    )

    gtest_discover_tests(test_data_processor)
endif()