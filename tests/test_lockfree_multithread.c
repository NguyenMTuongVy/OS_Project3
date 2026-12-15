
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <stdatomic.h>
#include <sched.h>
#include <stdint.h>

#include "lockfree_queue.h"

#define NUM_PRODUCERS 3
#define NUM_CONSUMERS 2
#define EVENTS_PER_PRODUCER 1000
#define TOTAL_EVENTS (NUM_PRODUCERS * EVENTS_PER_PRODUCER)
#define QUEUE_CAPACITY 64

static Queue queue;

static atomic_int start_flag;
static atomic_int producers_expected;
static atomic_int producers_finished;

static atomic_int consumed_count;
static atomic_int invalid_count;
static atomic_int enqueue_errors;

static atomic_int seen[TOTAL_EVENTS];

typedef struct {
    int producer_id;
} ProducerArgs;

static void *producer_thread(void *arg) {
    ProducerArgs *args = (ProducerArgs *)arg;

    /* Wait until all thread creation is complete. */
    while (!atomic_load(&start_flag)) {
        sched_yield();
    }

    for (int i = 0; i < EVENTS_PER_PRODUCER; i++) {
        TelemetryEvent event = {
            .event_id = (uint64_t)(
                (args->producer_id - 1) * EVENTS_PER_PRODUCER + i + 1
            ),
            .timestamp_ns = (uint64_t)i,
            .producer_id = (uint32_t)args->producer_id,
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

            /* A real queue error must not be retried forever. */
            atomic_fetch_add(&enqueue_errors, 1);
            goto producer_finished;
        }
    }

producer_finished:
    atomic_fetch_add(&producers_finished, 1);
    return NULL;
}

static void *consumer_thread(void *arg) {
    (void)arg;

    /* Do not consume before thread creation is complete. */
    while (!atomic_load(&start_flag)) {
        sched_yield();
    }

    TelemetryEvent event;

    for (;;) {
        QueueStatus status = queue_dequeue(&queue, &event);

        if (status == QUEUE_SUCCESS) {
            atomic_fetch_add(&consumed_count, 1);

            if (event.event_id < 1 ||
                event.event_id > TOTAL_EVENTS) {
                atomic_fetch_add(&invalid_count, 1);
                continue;
            }

            int previous = atomic_fetch_add(
                &seen[event.event_id - 1], 1
            );

            /* An event ID received more than once is a duplicate. */
            if (previous >= 1) {
                printf("[ERROR] Duplicate event ID: %llu\n",
                       (unsigned long long)event.event_id);
            }

            continue;
        }

        if (status == QUEUE_EMPTY) {
            /*
             * Exit only when every producer has finished
             * and the queue is empty.
             */
            if (atomic_load(&producers_finished) >=
                atomic_load(&producers_expected)) {
                break;
            }

            sched_yield();
            continue;
        }

        /* Unexpected dequeue error. */
        atomic_fetch_add(&invalid_count, 1);
        sched_yield();
    }

    return NULL;
}

int main(void) {
    printf("========================================\n");
    printf(" LOCK-FREE MULTITHREADED QUEUE TEST\n");
    printf("========================================\n");

    queue = lockfree_queue_create(QUEUE_CAPACITY);

    if (queue.context == NULL) {
        printf("[FAIL] Queue creation failed!\n");
        return EXIT_FAILURE;
    }

    atomic_init(&start_flag, 0);
    atomic_init(&producers_expected, 0);
    atomic_init(&producers_finished, 0);
    atomic_init(&consumed_count, 0);
    atomic_init(&invalid_count, 0);
    atomic_init(&enqueue_errors, 0);

    for (int i = 0; i < TOTAL_EVENTS; i++) {
        atomic_init(&seen[i], 0);
    }

    pthread_t producers[NUM_PRODUCERS];
    pthread_t consumers[NUM_CONSUMERS];

    ProducerArgs producer_args[NUM_PRODUCERS];

    int created_producers = 0;
    int created_consumers = 0;

    printf("[INFO] Queue capacity: %d\n", QUEUE_CAPACITY);
    printf("[INFO] Requested producers: %d\n", NUM_PRODUCERS);
    printf("[INFO] Requested consumers: %d\n", NUM_CONSUMERS);
    printf("[INFO] Events per producer: %d\n",
           EVENTS_PER_PRODUCER);

    /*
     * Create consumers first. They wait at start_flag,
     * so they cannot exit before producer setup is complete.
     */
    for (int i = 0; i < NUM_CONSUMERS; i++) {
        if (pthread_create(
                &consumers[i],
                NULL,
                consumer_thread,
                NULL) != 0) {
            printf("[ERROR] Could not create consumer %d.\n", i + 1);
            break;
        }

        created_consumers++;
    }

    /*
     * If no consumer could be created, do not start producers.
     */
    if (created_consumers == 0) {
        atomic_store(&producers_expected, 0);
        atomic_store(&start_flag, 1);
        queue_destroy(&queue);
        printf("[FAIL] No consumer threads could be created.\n");
        return EXIT_FAILURE;
    }

    for (int i = 0; i < NUM_PRODUCERS; i++) {
        producer_args[i].producer_id = i + 1;

        if (pthread_create(
                &producers[i],
                NULL,
                producer_thread,
                &producer_args[i]) != 0) {
            printf("[ERROR] Could not create producer %d.\n", i + 1);
            break;
        }

        created_producers++;
    }

    /*
     * Publish the actual producer count before releasing
     * all worker threads.
     */
    atomic_store(&producers_expected, created_producers);
    atomic_store(&start_flag, 1);

    for (int i = 0; i < created_producers; i++) {
        pthread_join(producers[i], NULL);
    }

    for (int i = 0; i < created_consumers; i++) {
        pthread_join(consumers[i], NULL);
    }

    int missing_count = 0;
    int duplicate_count = 0;

    int expected_events =
        created_producers * EVENTS_PER_PRODUCER;

    for (int i = 0; i < expected_events; i++) {
        int count = atomic_load(&seen[i]);

        if (count == 0) {
            missing_count++;
        } else if (count > 1) {
            duplicate_count += count - 1;
        }
    }

    int total_consumed = atomic_load(&consumed_count);
    int invalid_events = atomic_load(&invalid_count);
    int producer_errors = atomic_load(&enqueue_errors);

    printf("\n========== TEST RESULTS ==========\n");
    printf("Producers successfully created: %d/%d\n",
           created_producers, NUM_PRODUCERS);
    printf("Consumers successfully created: %d/%d\n",
           created_consumers, NUM_CONSUMERS);
    printf("Expected events: %d\n", expected_events);
    printf("Total events consumed: %d\n", total_consumed);
    printf("Missing events: %d\n", missing_count);
    printf("Duplicate events: %d\n", duplicate_count);
    printf("Invalid events/errors: %d\n", invalid_events);
    printf("Producer enqueue errors: %d\n", producer_errors);

    int passed =
        created_producers == NUM_PRODUCERS &&
        created_consumers == NUM_CONSUMERS &&
        total_consumed == expected_events &&
        missing_count == 0 &&
        duplicate_count == 0 &&
        invalid_events == 0 &&
        producer_errors == 0;

    if (passed) {
        printf("\n[PASS] MULTITHREADED TEST PASSED!\n");
    } else {
        printf("\n[FAIL] MULTITHREADED TEST FAILED!\n");
    }

    queue_destroy(&queue);

    return passed ? EXIT_SUCCESS : EXIT_FAILURE;
}
