cmake_minimum_required(VERSION 3.16)
project(Pulse LANGUAGES CXX)

option(PULSE_ADVANCED "Build and test Synchronizer and Bulletin" OFF)
option(PULSE_SANITIZERS "Enable AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
option(PULSE_TSAN "Enable ThreadSanitizer" OFF)

if(PULSE_SANITIZERS AND PULSE_TSAN)
    message(FATAL_ERROR "Use separate build directories for TSan and ASan/UBSan.")
endif()

if((PULSE_SANITIZERS OR PULSE_TSAN) AND
   (MSVC OR NOT CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang"))
    message(FATAL_ERROR "The optional sanitizer flags require GCC or Clang.")
endif()

set(THREADS_PREFER_PTHREAD_FLAG ON)
find_package(Threads REQUIRED)

enable_testing()

set(suite "${CMAKE_CURRENT_SOURCE_DIR}/sensor.cpp")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${suite}")
file(STRINGS "${suite}" cases REGEX "^TEST_CASE[(][a-z0-9_]+[)]")

function(add_pulse target)
    add_executable(${target} sensor.cpp sensor.hpp)
    target_compile_definitions(${target} PRIVATE ${ARGN})
    target_compile_features(${target} PRIVATE cxx_std_17)
    set_target_properties(${target} PROPERTIES CXX_EXTENSIONS OFF)
    target_link_libraries(${target} PRIVATE Threads::Threads)

    if(PULSE_ADVANCED)
        target_compile_definitions(${target} PRIVATE PULSE_ADVANCED)
    endif()

    if(MSVC)
        target_compile_options(${target} PRIVATE /W4 /utf-8)
    else()
        target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic)
    endif()

    if(PULSE_SANITIZERS)
        target_compile_options(${target} PRIVATE -fsanitize=address,undefined
            -fno-sanitize-recover=all -fno-omit-frame-pointer -g)
        target_link_options(${target} PRIVATE -fsanitize=address,undefined
            -fno-sanitize-recover=all)
    elseif(PULSE_TSAN)
        target_compile_options(${target} PRIVATE -fsanitize=thread -fno-omit-frame-pointer -g)
        target_link_options(${target} PRIVATE -fsanitize=thread)
    endif()
endfunction()

add_pulse(pulse)
add_pulse(pulse_tests PULSE_TESTS)

foreach(line IN LISTS cases)
    string(REGEX REPLACE "^TEST_CASE[(]([a-z0-9_]+)[)].*" "\\1" name "${line}")
    string(REGEX REPLACE "_.*" "" group "${name}")

    if(NOT PULSE_ADVANCED AND group MATCHES "^(sync|bulletin)$")
        continue()
    endif()

    add_test(NAME "${name}" COMMAND pulse_tests "${name}")
    set_tests_properties("${name}" PROPERTIES LABELS "${group}" TIMEOUT 15)
endforeach()
