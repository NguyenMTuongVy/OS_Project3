
cmake_minimum_required(VERSION 3.20)

project(OS_Project3 C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_C_EXTENSIONS OFF)

find_package(Threads REQUIRED)

enable_testing()

# Common compiler warnings
function(configure_target target_name)
    target_include_directories(${target_name} PRIVATE include)

    target_compile_options(${target_name} PRIVATE
        -Wall
        -Wextra
        -Wpedantic
    )
endfunction()

# Helper for queue tests
function(add_queue_test target_name test_source queue_source)
    add_executable(${target_name}
        ${test_source}
        src/queue_interface.c
        ${queue_source}
    )

    configure_target(${target_name})
    target_link_libraries(${target_name} PRIVATE Threads::Threads)

    add_test(
        NAME ${target_name}
        COMMAND ${target_name}
    )
endfunction()


# ==========================================
# Main Application
# ==========================================

add_executable(project3
    src/main.c
    src/telemetry_event.c
    src/queue_interface.c
    src/mutex_queue.c
)

configure_target(project3)
target_link_libraries(project3 PRIVATE Threads::Threads)


# ==========================================
# Mutex Queue Tests
# ==========================================

add_queue_test(
    test_mutex_queue
    tests/test_mutex_queue.c
    src/mutex_queue.c
)

add_queue_test(
    test_multithread
    tests/test_multithread.c
    src/mutex_queue.c
)


# ==========================================
# Lock-Free Queue Functional Tests
# ==========================================

add_queue_test(
    test_lockfree_queue
    tests/test_lockfree_queue.c
    src/lockfree_queue.c
)

add_queue_test(
    test_lockfree_multithread
    tests/test_lockfree_multithread.c
    src/lockfree_queue.c
)

add_queue_test(
    test_lockfree_ordering
    tests/test_lockfree_ordering.c
    src/lockfree_queue.c
)

add_queue_test(
    test_lockfree_stress
    tests/test_lockfree_stress.c
    src/lockfree_queue.c
)

add_queue_test(
    test_lockfree_reuse
    tests/test_lockfree_reuse.c
    src/lockfree_queue.c
)

add_queue_test(
    test_lockfree_randomized
    tests/test_lockfree_randomized.c
    src/lockfree_queue.c
)


# ==========================================
# Atomic Capability Test
# ==========================================

add_executable(test_atomic_capabilities
    tests/test_atomic_capabilities.c
)

configure_target(test_atomic_capabilities)

add_test(
    NAME test_atomic_capabilities
    COMMAND test_atomic_capabilities
)


# ==========================================
# Actual Lock-Free Queue Stalled-Producer Test
# ==========================================

add_executable(test_stalled_producer
    tests/test_stalled_producer.c
    src/queue_interface.c
    src/lockfree_queue.c
)

configure_target(test_stalled_producer)

target_compile_definitions(test_stalled_producer PRIVATE
    LOCKFREE_QUEUE_TEST_HOOK=1
)

target_link_libraries(test_stalled_producer PRIVATE Threads::Threads)

add_test(
    NAME test_stalled_producer
    COMMAND test_stalled_producer
)


# ==========================================
# Performance Benchmark
# ==========================================

add_executable(benchmark
    tests/benchmark.c
    src/queue_interface.c
    src/mutex_queue.c
    src/lockfree_queue.c
)

configure_target(benchmark)
target_link_libraries(benchmark PRIVATE Threads::Threads)
