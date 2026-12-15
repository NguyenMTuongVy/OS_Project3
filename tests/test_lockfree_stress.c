
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <pthread.h>
#include <stdatomic.h>
#include <sched.h>

#include "lockfree_queue.h"

#define EVENTS_PER_PRODUCER 1000
#define NUM_CONFIGS 5

typedef struct {
    Queue queue;
    int num_producers;
    int num_consumers;
    int events_per_producer;
    int total_events;

    atomic_int start_flag;
    atomic_int producers_finished;
    atomic_int consumed_count;
    atomic_int invalid_count;
    atomic_int enqueue_errors;

    atomic_uint *seen;
} StressContext;

typedef struct {
    StressContext *context;
    int producer_id;
} ProducerArgs;

static void *producer_thread(void *arg) {
    ProducerArgs *args = (ProducerArgs *)arg;
    StressContext *ctx = args->context;

    while (!atomic_load(&ctx->start_flag)) {
        sched_yield();
    }

    for (int i = 0; i < ctx->events_per_producer; i++) {
        TelemetryEvent event = {
            .event_id = (uint64_t)(
                args->producer_id * ctx->events_per_producer + i + 1
            ),
            .timestamp_ns = (uint64_t)i,
            .producer_id = (uint32_t)(args->producer_id + 1),
            .event_type = EVENT_CPU_SCHEDULING,
            .payload = (uint64_t)i
        };

        for (;;) {
            QueueStatus status = queue_enqueue(&ctx->queue, &event);

            if (status == QUEUE_SUCCESS) {
                break;
            }

            if (status == QUEUE_FULL) {
                sched_yield();
                continue;
            }

            atomic_fetch_add(&ctx->enqueue_errors, 1);
            goto producer_finished;
        }
    }

producer_finished:
    atomic_fetch_add(&ctx->producers_finished, 1);
    return NULL;
}

static void *consumer_thread(void *arg) {
    StressContext *ctx = (StressContext *)arg;

    while (!atomic_load(&ctx->start_flag)) {
        sched_yield();
    }

    for (;;) {
        TelemetryEvent event;
        QueueStatus status = queue_dequeue(&ctx->queue, &event);

        if (status == QUEUE_SUCCESS) {
            atomic_fetch_add(&ctx->consumed_count, 1);

            if (event.event_id < 1 ||
                event.event_id > (uint64_t)ctx->total_events) {
                atomic_fetch_add(&ctx->invalid_count, 1);
                continue;
            }

            atomic_fetch_add(&ctx->seen[event.event_id - 1], 1);
            continue;
        }

        if (status == QUEUE_EMPTY) {
            if (atomic_load(&ctx->producers_finished) ==
                ctx->num_producers) {
                break;
            }

            sched_yield();
            continue;
        }

        atomic_fetch_add(&ctx->invalid_count, 1);
        sched_yield();
    }

    return NULL;
}

static int run_stress_case(
    int case_number,
    int num_producers,
    int num_consumers,
    size_t capacity
) {
    StressContext ctx = {0};

    ctx.num_producers = num_producers;
    ctx.num_consumers = num_consumers;
    ctx.events_per_producer = EVENTS_PER_PRODUCER;
    ctx.total_events = num_producers * EVENTS_PER_PRODUCER;

    atomic_init(&ctx.start_flag, 0);
    atomic_init(&ctx.producers_finished, 0);
    atomic_init(&ctx.consumed_count, 0);
    atomic_init(&ctx.invalid_count, 0);
    atomic_init(&ctx.enqueue_errors, 0);

    ctx.queue = lockfree_queue_create(capacity);

    if (ctx.queue.context == NULL) {
        printf("[FAIL] Case %d: queue creation failed.\n", case_number);
        return 0;
    }

    ctx.seen = calloc((size_t)ctx.total_events, sizeof(atomic_uint));

    if (ctx.seen == NULL) {
        printf("[FAIL] Case %d: memory allocation failed.\n", case_number);
        queue_destroy(&ctx.queue);
        return 0;
    }

    for (int i = 0; i < ctx.total_events; i++) {
        atomic_init(&ctx.seen[i], 0);
    }

    pthread_t producers[8];
    pthread_t consumers[4];
    ProducerArgs producer_args[8];

    int created_producers = 0;
    int created_consumers = 0;

    printf("\n----------------------------------------\n");
    printf("STRESS CASE %d\n", case_number);
    printf("Producers: %d | Consumers: %d | Capacity: %zu\n",
           num_producers, num_consumers, capacity);
    printf("Events per producer: %d\n", EVENTS_PER_PRODUCER);

    for (int i = 0; i < num_consumers; i++) {
        if (pthread_create(
                &consumers[i], NULL, consumer_thread, &ctx) != 0) {
            printf("[ERROR] Consumer creation failed.\n");
            break;
        }
        created_consumers++;
    }

    if (created_consumers == 0) {
        atomic_store(&ctx.start_flag, 1);
        free(ctx.seen);
        queue_destroy(&ctx.queue);
        printf("[FAIL] No consumers created.\n");
        return 0;
    }

    for (int i = 0; i < num_producers; i++) {
        producer_args[i].context = &ctx;
        producer_args[i].producer_id = i;

        if (pthread_create(
                &producers[i], NULL, producer_thread,
                &producer_args[i]) != 0) {
            printf("[ERROR] Producer creation failed.\n");
            break;
        }
        created_producers++;
    }

    ctx.num_producers = created_producers;
    ctx.total_events = created_producers * EVENTS_PER_PRODUCER;

    atomic_store(&ctx.start_flag, 1);

    for (int i = 0; i < created_producers; i++) {
        pthread_join(producers[i], NULL);
    }

    for (int i = 0; i < created_consumers; i++) {
        pthread_join(consumers[i], NULL);
    }

    int missing = 0;
    int duplicates = 0;

    for (int i = 0; i < ctx.total_events; i++) {
        unsigned int count = atomic_load(&ctx.seen[i]);

        if (count == 0) {
            missing++;
        } else if (count > 1) {
            duplicates += (int)(count - 1);
        }
    }

    int consumed = atomic_load(&ctx.consumed_count);
    int invalid = atomic_load(&ctx.invalid_count);
    int enqueue_errors = atomic_load(&ctx.enqueue_errors);

    int passed =
        created_producers == num_producers &&
        created_consumers == num_consumers &&
        consumed == ctx.total_events &&
        missing == 0 &&
        duplicates == 0 &&
        invalid == 0 &&
        enqueue_errors == 0;

    printf("Expected events: %d\n", ctx.total_events);
    printf("Consumed events: %d\n", consumed);
    printf("Missing events: %d\n", missing);
    printf("Duplicate events: %d\n", duplicates);
    printf("Invalid events: %d\n", invalid);
    printf("Enqueue errors: %d\n", enqueue_errors);
    printf("Result: %s\n", passed ? "PASS" : "FAIL");

    free(ctx.seen);
    queue_destroy(&ctx.queue);

    return passed;
}

int main(void) {
    const int producers[NUM_CONFIGS] = {1, 2, 4, 4, 8};
    const int consumers[NUM_CONFIGS] = {1, 2, 2, 4, 4};
    const size_t capacities[NUM_CONFIGS] = {8, 32, 64, 128, 256};

    int passed_cases = 0;

    printf("========================================\n");
    printf(" LOCK-FREE QUEUE STRESS TEST\n");
    printf("========================================\n");

    for (int i = 0; i < NUM_CONFIGS; i++) {
        if (run_stress_case(
                i + 1,
                producers[i],
                consumers[i],
                capacities[i])) {
            passed_cases++;
        }
    }

    printf("\n========== FINAL STRESS RESULTS ==========\n");
    printf("Configurations passed: %d/%d\n",
           passed_cases, NUM_CONFIGS);

    if (passed_cases == NUM_CONFIGS) {
        printf("[PASS] ALL STRESS TESTS PASSED!\n");
        return EXIT_SUCCESS;
    }

    printf("[FAIL] SOME STRESS TESTS FAILED!\n");
    return EXIT_FAILURE;
}

