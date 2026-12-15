
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <stdatomic.h>
#include <sched.h>

#include "mutex_queue.h"

#define NUM_PRODUCERS 3
#define NUM_CONSUMERS 2
#define EVENTS_PER_PRODUCER 1000
#define TOTAL_EVENTS (NUM_PRODUCERS * EVENTS_PER_PRODUCER)
#define QUEUE_CAPACITY 64

static Queue queue;

static atomic_int consumed_count = 0;
static atomic_int seen[TOTAL_EVENTS];

typedef struct {
    int producer_id;
} ProducerArgs;

void *producer_thread(void *arg) {
    ProducerArgs *args = (ProducerArgs *)arg;

    for (int i = 0; i < EVENTS_PER_PRODUCER; i++) {
        TelemetryEvent event = {
            .event_id =
            (uint64_t)((args->producer_id - 1) *
            EVENTS_PER_PRODUCER + i + 1),
            .timestamp_ns = (uint64_t)i,
            .producer_id = (uint32_t)args->producer_id,
            .event_type = EVENT_CPU_SCHEDULING,
            .payload = (uint64_t)i
        };

        while (queue_enqueue(&queue, &event) != QUEUE_SUCCESS) {
            sched_yield();
        }
    }

    return NULL;
}

void *consumer_thread(void *arg) {
    (void)arg;

    TelemetryEvent event;

    while (atomic_load(&consumed_count) < TOTAL_EVENTS) {

        if (queue_dequeue(&queue, &event) == QUEUE_SUCCESS) {

            if (event.event_id < 1 ||
                event.event_id > TOTAL_EVENTS) {
                continue;
            }

            atomic_fetch_add(
                &seen[event.event_id - 1], 1
            );

            atomic_fetch_add(&consumed_count, 1);

        } else {
            sched_yield();
        }
    }

    return NULL;
}

int main(void) {

    printf("====================================\n");
    printf(" MULTITHREADED PRODUCER-CONSUMER TEST\n");
    printf("====================================\n");

    queue = mutex_queue_create(QUEUE_CAPACITY);

    if (queue.context == NULL) {
        printf("[FAIL] Queue creation failed!\n");
        return 1;
    }

    pthread_t producers[NUM_PRODUCERS];
    pthread_t consumers[NUM_CONSUMERS];

    ProducerArgs producer_args[NUM_PRODUCERS];

    for (int i = 0; i < TOTAL_EVENTS; i++) {
        atomic_init(&seen[i], 0);
    }

    atomic_init(&consumed_count, 0);

    printf("[INFO] Starting %d producers...\n",
           NUM_PRODUCERS);

    printf("[INFO] Starting %d consumers...\n",
           NUM_CONSUMERS);

    for (int i = 0; i < NUM_CONSUMERS; i++) {
        if (pthread_create(
                &consumers[i],
                NULL,
                consumer_thread,
                NULL) != 0) {
            printf("[FAIL] Consumer creation failed!\n");
            exit(EXIT_FAILURE);
        }
    }

    for (int i = 0; i < NUM_PRODUCERS; i++) {
        producer_args[i].producer_id = i + 1;

        if (pthread_create(
                &producers[i],
                NULL,
                producer_thread,
                &producer_args[i]) != 0) {
            printf("[FAIL] Producer creation failed!\n");
            exit(EXIT_FAILURE);
        }
    }

    for (int i = 0; i < NUM_PRODUCERS; i++) {
        pthread_join(producers[i], NULL);
    }

    for (int i = 0; i < NUM_CONSUMERS; i++) {
        pthread_join(consumers[i], NULL);
    }

    int errors = 0;

    for (int i = 0; i < TOTAL_EVENTS; i++) {
        if (atomic_load(&seen[i]) != 1) {
            errors++;
        }
    }

    printf("\n========== TEST RESULTS ==========\n");

    printf("Total events produced: %d\n", TOTAL_EVENTS);

    printf("Total events consumed: %d\n",
           atomic_load(&consumed_count));

    printf("Missing or duplicate events: %d\n", errors);

    if (atomic_load(&consumed_count) == TOTAL_EVENTS &&
        errors == 0) {

        printf("\n[PASS] MULTITHREADED TEST PASSED!\n");

    } else {

        printf("\n[FAIL] MULTITHREADED TEST FAILED!\n");
    }

    queue_destroy(&queue);

    return errors == 0 &&
           atomic_load(&consumed_count) == TOTAL_EVENTS
           ? 0 : 1;
}
