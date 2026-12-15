
#include "lockfree_queue.h"

#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <inttypes.h>

#define PRODUCERS 4
#define CONSUMERS 4
#define EVENTS_PER_PRODUCER 10000
#define CAPACITY 64
#define TOTAL_EVENTS (PRODUCERS * EVENTS_PER_PRODUCER)

typedef struct {
    Queue *queue;
    uint32_t producer_id;
    uint64_t seed;
} ProducerArgs;

typedef struct {
    Queue *queue;
    uint64_t seed;
} ConsumerArgs;

static _Atomic int start_flag = 0;
static _Atomic int producers_finished = 0;

static _Atomic uint64_t consumed_count = 0;
static _Atomic uint64_t duplicate_count = 0;
static _Atomic uint64_t invalid_count = 0;
static _Atomic uint64_t enqueue_errors = 0;

static _Atomic unsigned char *seen;

/* Per-thread deterministic pseudo-random generator. */
static uint64_t next_random(uint64_t *state) {
    uint64_t x = *state;

    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;

    *state = x;
    return x;
}

/* Randomized scheduling pressure. */
static void random_yield(uint64_t *state) {
    if ((next_random(state) & 7U) == 0) {
        sched_yield();
    }
}

static void wait_for_start(void) {
    while (!atomic_load_explicit(
        &start_flag, memory_order_acquire)) {
        sched_yield();
    }
}

static void *producer_thread(void *arg) {
    ProducerArgs *args = (ProducerArgs *)arg;
    uint64_t random_state = args->seed;

    wait_for_start();

    for (uint64_t i = 0; i < EVENTS_PER_PRODUCER; i++) {
        TelemetryEvent event = {
            .event_id =
                (uint64_t)args->producer_id *
                EVENTS_PER_PRODUCER + i,
            .timestamp_ns = i,
            .producer_id = args->producer_id,
            .event_type = EVENT_CPU_SCHEDULING,
            .payload = i
        };

        for (;;) {
            QueueStatus status =
                queue_enqueue(args->queue, &event);

            if (status == QUEUE_SUCCESS) {
                break;
            }

            if (status != QUEUE_FULL) {
                atomic_fetch_add_explicit(
                    &enqueue_errors, 1,
                    memory_order_relaxed
                );
                goto finished;
            }

            random_yield(&random_state);
        }

        random_yield(&random_state);
    }

finished:
    atomic_fetch_add_explicit(
        &producers_finished, 1,
        memory_order_release
    );

    return NULL;
}

static void *consumer_thread(void *arg) {
    ConsumerArgs *args = (ConsumerArgs *)arg;
    uint64_t random_state = args->seed;

    wait_for_start();

    for (;;) {
        TelemetryEvent event;
        QueueStatus status =
            queue_dequeue(args->queue, &event);

        if (status == QUEUE_SUCCESS) {
            if (event.event_id >= TOTAL_EVENTS ||
                event.producer_id >= PRODUCERS) {
                atomic_fetch_add_explicit(
                    &invalid_count, 1,
                    memory_order_relaxed
                );
            } else {
                unsigned char previous =
                    atomic_exchange_explicit(
                        &seen[event.event_id],
                        1,
                        memory_order_relaxed
                    );

                if (previous != 0) {
                    atomic_fetch_add_explicit(
                        &duplicate_count, 1,
                        memory_order_relaxed
                    );
                }

                uint64_t expected_id =
                    (uint64_t)event.producer_id *
                    EVENTS_PER_PRODUCER +
                    (event.event_id %
                     EVENTS_PER_PRODUCER);

                if (event.event_id != expected_id ||
                    event.event_type != EVENT_CPU_SCHEDULING ||
                    event.payload !=
                    (event.event_id %
                     EVENTS_PER_PRODUCER)) {
                    atomic_fetch_add_explicit(
                        &invalid_count, 1,
                        memory_order_relaxed
                    );
                }
            }

            atomic_fetch_add_explicit(
                &consumed_count, 1,
                memory_order_relaxed
            );

            random_yield(&random_state);
        } else if (status == QUEUE_EMPTY) {
            if (atomic_load_explicit(
                    &producers_finished,
                    memory_order_acquire
                ) == PRODUCERS) {
                break;
            }

            random_yield(&random_state);
        } else {
            atomic_fetch_add_explicit(
                &invalid_count, 1,
                memory_order_relaxed
            );
            break;
        }
    }

    return NULL;
}

int main(int argc, char **argv) {
    uint64_t base_seed = UINT64_C(123456789);

    if (argc > 1) {
        char *end = NULL;
        base_seed = strtoull(argv[1], &end, 10);

        if (end == argv[1] || *end != '\0' ||
            base_seed == 0) {
            fprintf(stderr, "Invalid seed. Use a positive integer.\n");
            return 1;
        }
    }

    pthread_t producer_threads[PRODUCERS];
    pthread_t consumer_threads[CONSUMERS];

    ProducerArgs producer_args[PRODUCERS];
    ConsumerArgs consumer_args[CONSUMERS];

    seen = calloc(TOTAL_EVENTS, sizeof(*seen));

    if (seen == NULL) {
        fprintf(stderr, "Failed to allocate seen array.\n");
        return 1;
    }

    Queue queue = lockfree_queue_create(CAPACITY);

    if (queue.context == NULL) {
        fprintf(stderr, "Failed to create queue.\n");
        free(seen);
        return 1;
    }

    printf("========================================\n");
    printf(" LOCK-FREE RANDOMIZED STRESS TEST\n");
    printf("========================================\n");
    printf("Base seed: %" PRIu64 "\n", base_seed);
    printf("Producers: %d\n", PRODUCERS);
    printf("Consumers: %d\n", CONSUMERS);
    printf("Events per producer: %d\n",
           EVENTS_PER_PRODUCER);
    printf("Expected events: %d\n", TOTAL_EVENTS);
    printf("Queue capacity: %d\n", CAPACITY);

    int created_producers = 0;
    int created_consumers = 0;

    for (int i = 0; i < PRODUCERS; i++) {
        producer_args[i].queue = &queue;
        producer_args[i].producer_id = (uint32_t)i;
        producer_args[i].seed =
            base_seed ^ (UINT64_C(0x9E3779B97F4A7C15) *
                         (uint64_t)(i + 1));

        if (pthread_create(
                &producer_threads[i], NULL,
                producer_thread, &producer_args[i]
            ) != 0) {
            fprintf(stderr, "Failed to create producer %d.\n", i);
            exit(EXIT_FAILURE);
        }

        created_producers++;
    }

    for (int i = 0; i < CONSUMERS; i++) {
        consumer_args[i].queue = &queue;
        consumer_args[i].seed =
            base_seed ^ (UINT64_C(0xD1B54A32D192ED03) *
                         (uint64_t)(i + 1));

        if (pthread_create(
                &consumer_threads[i], NULL,
                consumer_thread, &consumer_args[i]
            ) != 0) {
            fprintf(stderr, "Failed to create consumer %d.\n", i);
            exit(EXIT_FAILURE);
        }

        created_consumers++;
    }

    printf("Created producers: %d/%d\n",
           created_producers, PRODUCERS);
    printf("Created consumers: %d/%d\n",
           created_consumers, CONSUMERS);

    atomic_store_explicit(
        &start_flag, 1, memory_order_release
    );

    for (int i = 0; i < PRODUCERS; i++) {
        pthread_join(producer_threads[i], NULL);
    }

    for (int i = 0; i < CONSUMERS; i++) {
        pthread_join(consumer_threads[i], NULL);
    }

    uint64_t missing = 0;

    for (uint64_t i = 0; i < TOTAL_EVENTS; i++) {
        if (atomic_load_explicit(
                &seen[i], memory_order_relaxed
            ) == 0) {
            missing++;
        }
    }

    uint64_t consumed = atomic_load_explicit(
        &consumed_count, memory_order_relaxed
    );
    uint64_t duplicates = atomic_load_explicit(
        &duplicate_count, memory_order_relaxed
    );
    uint64_t invalid = atomic_load_explicit(
        &invalid_count, memory_order_relaxed
    );
    uint64_t errors = atomic_load_explicit(
        &enqueue_errors, memory_order_relaxed
    );

    printf("\n========== TEST RESULTS ==========\n");
    printf("Seed: %" PRIu64 "\n", base_seed);
    printf("Expected events: %d\n", TOTAL_EVENTS);
    printf("Consumed events: %" PRIu64 "\n", consumed);
    printf("Missing events: %" PRIu64 "\n", missing);
    printf("Duplicate events: %" PRIu64 "\n", duplicates);
    printf("Invalid events: %" PRIu64 "\n", invalid);
    printf("Enqueue errors: %" PRIu64 "\n", errors);

    int passed =
        consumed == TOTAL_EVENTS &&
        missing == 0 &&
        duplicates == 0 &&
        invalid == 0 &&
        errors == 0;

    if (passed) {
        printf("\n[PASS] RANDOMIZED STRESS TEST PASSED!\n");
    } else {
        printf("\n[FAIL] RANDOMIZED STRESS TEST FAILED!\n");
    }

    queue_destroy(&queue);
    free(seen);

    return passed ? 0 : 1;
}

