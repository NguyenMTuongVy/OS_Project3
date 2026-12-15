
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <stdatomic.h>
#include <sched.h>
#include <stdint.h>

#include "lockfree_queue.h"

#define NUM_PRODUCERS 3
#define EVENTS_PER_PRODUCER 1000
#define TOTAL_EVENTS (NUM_PRODUCERS * EVENTS_PER_PRODUCER)
#define QUEUE_CAPACITY 64

static Queue queue;

static atomic_int start_flag;
static atomic_int producers_expected;
static atomic_int producers_finished;
static atomic_int consumed_count;
static atomic_int ordering_errors;
static atomic_int invalid_events;
static atomic_int enqueue_errors;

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

    /*
     * One consumer records dequeue order directly.
     * expected_next[p] stores the next expected payload
     * for producer p.
     */
    uint64_t expected_next[NUM_PRODUCERS] = {0};

    while (!atomic_load(&start_flag)) {
        sched_yield();
    }

    for (;;) {
        TelemetryEvent event;
        QueueStatus status = queue_dequeue(&queue, &event);

        if (status == QUEUE_SUCCESS) {
            atomic_fetch_add(&consumed_count, 1);

            if (event.producer_id < 1 ||
                event.producer_id > NUM_PRODUCERS) {
                atomic_fetch_add(&invalid_events, 1);
                continue;
            }

            uint32_t index = event.producer_id - 1;

            uint64_t expected_id =
                (uint64_t)index * EVENTS_PER_PRODUCER
                + expected_next[index] + 1;

            if (event.payload != expected_next[index] ||
                event.event_id != expected_id) {
                atomic_fetch_add(&ordering_errors, 1);

                printf(
                    "[ORDER ERROR] Producer %u: expected payload %llu, "
                    "received payload %llu (event ID %llu)\n",
                    event.producer_id,
                    (unsigned long long)expected_next[index],
                    (unsigned long long)event.payload,
                    (unsigned long long)event.event_id
                );
            } else {
                expected_next[index]++;
            }

            continue;
        }

        if (status == QUEUE_EMPTY) {
            if (atomic_load(&producers_finished) ==
                atomic_load(&producers_expected)) {
                break;
            }

            sched_yield();
            continue;
        }

        atomic_fetch_add(&invalid_events, 1);
        sched_yield();
    }

    /*
     * Verify that every producer's full sequence was received.
     */
    for (int i = 0; i < NUM_PRODUCERS; i++) {
        if (expected_next[i] != EVENTS_PER_PRODUCER) {
            printf(
                "[MISSING] Producer %d: received %llu/%d in order\n",
                i + 1,
                (unsigned long long)expected_next[i],
                EVENTS_PER_PRODUCER
            );

            atomic_fetch_add(&ordering_errors, 1);
        }
    }

    return NULL;
}

int main(void) {
    printf("========================================\n");
    printf(" LOCK-FREE PER-PRODUCER ORDERING TEST\n");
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
    atomic_init(&ordering_errors, 0);
    atomic_init(&invalid_events, 0);
    atomic_init(&enqueue_errors, 0);

    pthread_t producers[NUM_PRODUCERS];
    pthread_t consumer;
    ProducerArgs producer_args[NUM_PRODUCERS];

    if (pthread_create(
            &consumer,
            NULL,
            consumer_thread,
            NULL) != 0) {
        printf("[FAIL] Consumer creation failed!\n");
        queue_destroy(&queue);
        return EXIT_FAILURE;
    }

    int created_producers = 0;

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

    atomic_store(&producers_expected, created_producers);
    atomic_store(&start_flag, 1);

    for (int i = 0; i < created_producers; i++) {
        pthread_join(producers[i], NULL);
    }

    pthread_join(consumer, NULL);

    int expected_events =
        created_producers * EVENTS_PER_PRODUCER;

    int consumed = atomic_load(&consumed_count);
    int order_errors = atomic_load(&ordering_errors);
    int invalid = atomic_load(&invalid_events);
    int producer_errors = atomic_load(&enqueue_errors);

    printf("\n========== ORDERING TEST RESULTS ==========\n");
    printf("Producers created: %d/%d\n",
           created_producers, NUM_PRODUCERS);
    printf("Expected events: %d\n", expected_events);
    printf("Consumed events: %d\n", consumed);
    printf("Per-producer ordering errors: %d\n", order_errors);
    printf("Invalid events: %d\n", invalid);
    printf("Enqueue errors: %d\n", producer_errors);

    int passed =
        created_producers == NUM_PRODUCERS &&
        consumed == TOTAL_EVENTS &&
        order_errors == 0 &&
        invalid == 0 &&
        producer_errors == 0;

    if (passed) {
        printf("\n[PASS] PER-PRODUCER FIFO ORDERING TEST PASSED!\n");
    } else {
        printf("\n[FAIL] PER-PRODUCER FIFO ORDERING TEST FAILED!\n");
    }

    queue_destroy(&queue);

    return passed ? EXIT_SUCCESS : EXIT_FAILURE;
}

