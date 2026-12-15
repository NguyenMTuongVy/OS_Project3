
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <pthread.h>
#include <stdatomic.h>
#include <sched.h>

#include "lockfree_queue.h"

#define NUM_PRODUCERS 2
#define NUM_CONSUMERS 2
#define EVENTS_PER_PRODUCER 50000
#define TOTAL_EVENTS (NUM_PRODUCERS * EVENTS_PER_PRODUCER)
#define QUEUE_CAPACITY 2

static Queue queue;

static atomic_int start_flag;
static atomic_int producers_finished;
static atomic_int consumed_count;
static atomic_int invalid_count;
static atomic_int enqueue_errors;

static atomic_uint *seen;

typedef struct {
    int producer_id;
} ProducerArgs;

static void *producer_thread(void *arg) {
    ProducerArgs *args = (ProducerArgs *)arg;

    while (!atomic_load(&start_flag)) {
        sched_yield();
    }

    for (int i = 0; i < EVENTS_PER_PRODUCER; i++) {
        TelemetryEvent event = {
            .event_id = (uint64_t)(
                args->producer_id * EVENTS_PER_PRODUCER + i + 1
            ),
            .timestamp_ns = (uint64_t)i,
            .producer_id = (uint32_t)(args->producer_id + 1),
            .event_type = EVENT_CPU_SCHEDULING,
            .payload = (uint64_t)i
        };

        for (;;) {
            QueueStatus status = queue_enqueue(&queue, &event);

            if (status == QUEUE_SUCCESS) {
                break;
            }

            if (status == QUEUE_FULL) {
                sched_yield();
                continue;
            }

            atomic_fetch_add(&enqueue_errors, 1);
            goto finished;
        }
    }

finished:
    atomic_fetch_add(&producers_finished, 1);
    return NULL;
}

static void *consumer_thread(void *arg) {
    (void)arg;

    while (!atomic_load(&start_flag)) {
        sched_yield();
    }

    for (;;) {
        TelemetryEvent event;
        QueueStatus status = queue_dequeue(&queue, &event);

        if (status == QUEUE_SUCCESS) {
            atomic_fetch_add(&consumed_count, 1);

            if (event.event_id < 1 ||
                event.event_id > TOTAL_EVENTS) {
                atomic_fetch_add(&invalid_count, 1);
                continue;
            }

            atomic_fetch_add(&seen[event.event_id - 1], 1);
            continue;
        }

        if (status == QUEUE_EMPTY) {
            if (atomic_load(&producers_finished) ==
                NUM_PRODUCERS) {
                break;
            }

            sched_yield();
            continue;
        }

        atomic_fetch_add(&invalid_count, 1);
        sched_yield();
    }

    return NULL;
}

int main(void) {
    printf("========================================\n");
    printf(" SEQUENCE-TAGGED SLOT REUSE TEST\n");
    printf("========================================\n");

    printf("Queue capacity: %d\n", QUEUE_CAPACITY);
    printf("Producers: %d\n", NUM_PRODUCERS);
    printf("Consumers: %d\n", NUM_CONSUMERS);
    printf("Events per producer: %d\n", EVENTS_PER_PRODUCER);

    queue = lockfree_queue_create(QUEUE_CAPACITY);

    if (queue.context == NULL) {
        printf("[FAIL] Queue creation failed.\n");
        return EXIT_FAILURE;
    }

    seen = calloc(TOTAL_EVENTS, sizeof(atomic_uint));

    if (seen == NULL) {
        printf("[FAIL] Memory allocation failed.\n");
        queue_destroy(&queue);
        return EXIT_FAILURE;
    }

    atomic_init(&start_flag, 0);
    atomic_init(&producers_finished, 0);
    atomic_init(&consumed_count, 0);
    atomic_init(&invalid_count, 0);
    atomic_init(&enqueue_errors, 0);

    for (int i = 0; i < TOTAL_EVENTS; i++) {
        atomic_init(&seen[i], 0);
    }

    pthread_t producers[NUM_PRODUCERS];
    pthread_t consumers[NUM_CONSUMERS];
    ProducerArgs args[NUM_PRODUCERS];

    int created_consumers = 0;
    int created_producers = 0;

    for (int i = 0; i < NUM_CONSUMERS; i++) {
        if (pthread_create(
                &consumers[i], NULL, consumer_thread, NULL) != 0) {
            printf("[FAIL] Consumer creation failed.\n");
            break;
        }
        created_consumers++;
    }

    if (created_consumers != NUM_CONSUMERS) {
        atomic_store(&start_flag, 1);

        for (int i = 0; i < created_consumers; i++) {
            pthread_join(consumers[i], NULL);
        }

        free(seen);
        queue_destroy(&queue);
        return EXIT_FAILURE;
    }

    for (int i = 0; i < NUM_PRODUCERS; i++) {
        args[i].producer_id = i;

        if (pthread_create(
                &producers[i], NULL, producer_thread, &args[i]) != 0) {
            printf("[FAIL] Producer creation failed.\n");
            break;
        }
        created_producers++;
    }

    atomic_store(&start_flag, 1);

    for (int i = 0; i < created_producers; i++) {
        pthread_join(producers[i], NULL);
    }

    /*
     * If producer creation partially failed, the test is invalid.
     * Consumers still terminate because they observe finished producers.
     */
    if (created_producers != NUM_PRODUCERS) {
        /*
         * The successfully created producers have finished.
         * The consumers can now drain the queue and exit.
         */
    }

    pthread_join(consumers[0], NULL);
    pthread_join(consumers[1], NULL);

    int missing = 0;
    int duplicates = 0;

    for (int i = 0; i < TOTAL_EVENTS; i++) {
        unsigned int count = atomic_load(&seen[i]);

        if (count == 0) {
            missing++;
        } else if (count > 1) {
            duplicates += (int)(count - 1);
        }
    }

    int consumed = atomic_load(&consumed_count);
    int invalid = atomic_load(&invalid_count);
    int errors = atomic_load(&enqueue_errors);

    int passed =
        created_producers == NUM_PRODUCERS &&
        consumed == TOTAL_EVENTS &&
        missing == 0 &&
        duplicates == 0 &&
        invalid == 0 &&
        errors == 0;

    printf("\n========== REUSE TEST RESULTS ==========\n");
    printf("Expected events: %d\n", TOTAL_EVENTS);
    printf("Consumed events: %d\n", consumed);
    printf("Missing events: %d\n", missing);
    printf("Duplicate events: %d\n", duplicates);
    printf("Invalid events: %d\n", invalid);
    printf("Enqueue errors: %d\n", errors);

    printf("\n%s\n", passed
        ? "[PASS] SLOT REUSE TEST PASSED!"
        : "[FAIL] SLOT REUSE TEST FAILED!");

    free(seen);
    queue_destroy(&queue);

    return passed ? EXIT_SUCCESS : EXIT_FAILURE;
}

