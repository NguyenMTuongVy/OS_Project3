
#define _POSIX_C_SOURCE 200809L

#include "mutex_queue.h"
#include "lockfree_queue.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sched.h>
#include <time.h>
#include <sys/resource.h>

#define MAX_PRODUCERS 8
#define MAX_CONSUMERS 8
#define BENCHMARK_RUNS 10
#define QUEUE_CAPACITY 1024
#define EVENTS_PER_PRODUCER 20000

typedef struct {
    int producers;
    int consumers;
} BenchmarkConfig;

static const BenchmarkConfig configurations[] = {
    {1, 1},
    {2, 2},
    {4, 2},
    {4, 4},
    {8, 4}
};

#define CONFIG_COUNT \
    (sizeof(configurations) / sizeof(configurations[0]))

typedef struct {
    Queue *queue;

    int producer_id;
    int producer_count;
    int events_per_producer;
    int total_events;

    _Atomic int *start_flag;
    _Atomic int *producers_finished;

    _Atomic unsigned int *seen;
    uint64_t *latencies;
    _Atomic size_t *latency_count;

    _Atomic size_t *producer_consumed;
    double *producer_time_ms;

    _Atomic size_t *consumed;
    _Atomic size_t *errors;
    _Atomic size_t *duplicates;
    _Atomic size_t *invalid;
} BenchmarkContext;

typedef struct {
    BenchmarkContext *context;
    int producer_id;
} ProducerArgs;

typedef struct {
    double wall_ms;
    double throughput;
    double average_latency_us;
    double p95_latency_us;
    double p99_latency_us;
    double fairness_index;
    double cpu_user_ms;
    double cpu_system_ms;
    double cpu_percent;

    size_t consumed;
    size_t errors;
    size_t duplicates;
    size_t invalid;
    size_t missing;
} BenchmarkResult;


/* Read monotonic clock in nanoseconds. */
static uint64_t now_ns(void) {
    struct timespec ts;

    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
        perror("clock_gettime");
        exit(EXIT_FAILURE);
    }

    return (uint64_t)ts.tv_sec * UINT64_C(1000000000)
         + (uint64_t)ts.tv_nsec;
}


static double elapsed_ms(uint64_t start, uint64_t end) {
    return (double)(end - start) / 1000000.0;
}


static double timeval_ms(struct timeval value) {
    return (double)value.tv_sec * 1000.0
         + (double)value.tv_usec / 1000.0;
}


static void wait_for_start(_Atomic int *flag) {
    while (!atomic_load_explicit(
        flag, memory_order_acquire
    )) {
        sched_yield();
    }
}


static int compare_uint64(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a;
    uint64_t y = *(const uint64_t *)b;

    return (x > y) - (x < y);
}


static double percentile_us(
    const uint64_t *values,
    size_t count,
    double percentile
) {
    if (count == 0) {
        return 0.0;
    }

    size_t index =
        (size_t)(percentile / 100.0 * (double)count);

    if (index >= count) {
        index = count - 1;
    }

    return (double)values[index] / 1000.0;
}


/* Producer thread. */
static void *producer_thread(void *arg) {
    ProducerArgs *args = (ProducerArgs *)arg;
    BenchmarkContext *ctx = args->context;

    int id = args->producer_id;

    wait_for_start(ctx->start_flag);

    uint64_t producer_start = now_ns();

    for (int i = 0; i < ctx->events_per_producer; i++) {
        uint64_t event_id =
            (uint64_t)id *
            (uint64_t)ctx->events_per_producer +
            (uint64_t)i;

        TelemetryEvent event = {
            .event_id = event_id,
            .timestamp_ns = 0,
            .producer_id = (uint32_t)id,
            .event_type = EVENT_CPU_SCHEDULING,
            .payload = (uint64_t)i
        };

        for (;;) {
            /*
             * Timestamp is refreshed for every attempt.
             * Only a successful enqueue is measured.
             */
            event.timestamp_ns = now_ns();

            QueueStatus status =
                queue_enqueue(ctx->queue, &event);

            if (status == QUEUE_SUCCESS) {
                break;
            }

            if (status != QUEUE_FULL) {
                atomic_fetch_add_explicit(
                    ctx->errors, 1, memory_order_relaxed
                );

                goto producer_finished;
            }

            sched_yield();
        }
    }

producer_finished:

    ctx->producer_time_ms[id] =
        elapsed_ms(producer_start, now_ns());

    atomic_fetch_add_explicit(
        ctx->producers_finished,
        1,
        memory_order_release
    );

    return NULL;
}


/* Consumer thread. */
static void *consumer_thread(void *arg) {
    BenchmarkContext *ctx = (BenchmarkContext *)arg;

    wait_for_start(ctx->start_flag);

    for (;;) {
        TelemetryEvent event;

        QueueStatus status =
            queue_dequeue(ctx->queue, &event);

        if (status == QUEUE_SUCCESS) {
            uint64_t received_at = now_ns();

            atomic_fetch_add_explicit(
                ctx->consumed, 1, memory_order_relaxed
            );

            if (event.event_id >=
                    (uint64_t)ctx->total_events ||
                event.producer_id >=
                    (uint32_t)ctx->producer_count) {

                atomic_fetch_add_explicit(
                    ctx->invalid, 1, memory_order_relaxed
                );

                continue;
            }

            int producer_id = (int)event.producer_id;

            if (event.payload >=
                    (uint64_t)ctx->events_per_producer ||
                event.event_id !=
                    (uint64_t)producer_id *
                    (uint64_t)ctx->events_per_producer +
                    event.payload ||
                event.event_type != EVENT_CPU_SCHEDULING) {

                atomic_fetch_add_explicit(
                    ctx->invalid, 1, memory_order_relaxed
                );

                continue;
            }

            unsigned int previous =
                atomic_exchange_explicit(
                    &ctx->seen[event.event_id],
                    1,
                    memory_order_relaxed
                );

            if (previous != 0) {
                atomic_fetch_add_explicit(
                    ctx->duplicates, 1, memory_order_relaxed
                );

                continue;
            }

            atomic_fetch_add_explicit(
                &ctx->producer_consumed[producer_id],
                1,
                memory_order_relaxed
            );

            if (received_at >= event.timestamp_ns) {
                size_t index =
                    atomic_fetch_add_explicit(
                        ctx->latency_count,
                        1,
                        memory_order_relaxed
                    );

                if (index < (size_t)ctx->total_events) {
                    ctx->latencies[index] =
                        received_at - event.timestamp_ns;
                } else {
                    atomic_fetch_add_explicit(
                        ctx->errors, 1, memory_order_relaxed
                    );
                }
            }

        } else if (status == QUEUE_EMPTY) {

            if (atomic_load_explicit(
                    ctx->producers_finished,
                    memory_order_acquire
                ) == ctx->producer_count) {
                break;
            }

            sched_yield();

        } else {
            atomic_fetch_add_explicit(
                ctx->errors, 1, memory_order_relaxed
            );

            break;
        }
    }

    return NULL;
}


/* Run one benchmark. */
static BenchmarkResult run_benchmark(
    int use_lockfree,
    BenchmarkConfig config
) {
    BenchmarkResult result = {0};

    int total_events =
        config.producers * EVENTS_PER_PRODUCER;

    Queue queue = use_lockfree
        ? lockfree_queue_create(QUEUE_CAPACITY)
        : mutex_queue_create(QUEUE_CAPACITY);

    if (queue.context == NULL) {
        fprintf(stderr, "Queue creation failed.\n");
        result.errors++;
        return result;
    }

    _Atomic unsigned int *seen =
        calloc((size_t)total_events, sizeof(*seen));

    uint64_t *latencies =
        calloc((size_t)total_events, sizeof(*latencies));

    _Atomic size_t *producer_consumed =
        calloc((size_t)config.producers,
               sizeof(*producer_consumed));

    double *producer_time_ms =
        calloc((size_t)config.producers,
               sizeof(*producer_time_ms));

    if (seen == NULL ||
        latencies == NULL ||
        producer_consumed == NULL ||
        producer_time_ms == NULL) {

        fprintf(stderr, "Memory allocation failed.\n");

        free(seen);
        free(latencies);
        free(producer_consumed);
        free(producer_time_ms);

        queue_destroy(&queue);

        result.errors++;
        return result;
    }

    for (int i = 0; i < total_events; i++) {
        atomic_init(&seen[i], 0);
    }

    for (int i = 0; i < config.producers; i++) {
        atomic_init(&producer_consumed[i], 0);
    }

    _Atomic int start_flag;
    _Atomic int producers_finished;

    _Atomic size_t consumed;
    _Atomic size_t errors;
    _Atomic size_t duplicates;
    _Atomic size_t invalid;
    _Atomic size_t latency_count;

    atomic_init(&start_flag, 0);
    atomic_init(&producers_finished, 0);

    atomic_init(&consumed, 0);
    atomic_init(&errors, 0);
    atomic_init(&duplicates, 0);
    atomic_init(&invalid, 0);
    atomic_init(&latency_count, 0);

    BenchmarkContext ctx = {
        .queue = &queue,

        .producer_count = config.producers,
        .events_per_producer = EVENTS_PER_PRODUCER,
        .total_events = total_events,

        .start_flag = &start_flag,
        .producers_finished = &producers_finished,

        .seen = seen,
        .latencies = latencies,
        .latency_count = &latency_count,

        .producer_consumed = producer_consumed,
        .producer_time_ms = producer_time_ms,

        .consumed = &consumed,
        .errors = &errors,
        .duplicates = &duplicates,
        .invalid = &invalid
    };

    pthread_t producers[MAX_PRODUCERS];
    pthread_t consumers[MAX_CONSUMERS];

    ProducerArgs producer_args[MAX_PRODUCERS];

    /* Create producers. */
    for (int i = 0; i < config.producers; i++) {
        producer_args[i].context = &ctx;
        producer_args[i].producer_id = i;

        if (pthread_create(
                &producers[i],
                NULL,
                producer_thread,
                &producer_args[i]
            ) != 0) {

            fprintf(stderr, "Producer creation failed.\n");
            exit(EXIT_FAILURE);
        }
    }

    /* Create consumers. */
    for (int i = 0; i < config.consumers; i++) {
        if (pthread_create(
                &consumers[i],
                NULL,
                consumer_thread,
                &ctx
            ) != 0) {

            fprintf(stderr, "Consumer creation failed.\n");
            exit(EXIT_FAILURE);
        }
    }

    struct rusage cpu_start;
    struct rusage cpu_end;

    getrusage(RUSAGE_SELF, &cpu_start);

    uint64_t start_ns = now_ns();

    atomic_store_explicit(
        &start_flag, 1, memory_order_release
    );

    /* Wait for all producers. */
    for (int i = 0; i < config.producers; i++) {
        pthread_join(producers[i], NULL);
    }

    /* Wait for all consumers. */
    for (int i = 0; i < config.consumers; i++) {
        pthread_join(consumers[i], NULL);
    }

    uint64_t end_ns = now_ns();

    getrusage(RUSAGE_SELF, &cpu_end);

    result.wall_ms = elapsed_ms(start_ns, end_ns);

    result.consumed =
        atomic_load_explicit(&consumed, memory_order_relaxed);

    result.errors =
        atomic_load_explicit(&errors, memory_order_relaxed);

    result.duplicates =
        atomic_load_explicit(&duplicates, memory_order_relaxed);

    result.invalid =
        atomic_load_explicit(&invalid, memory_order_relaxed);

    size_t measured_latencies =
        atomic_load_explicit(
            &latency_count, memory_order_relaxed
        );

    /* Check missing events. */
    for (int i = 0; i < total_events; i++) {
        if (atomic_load_explicit(
                &seen[i], memory_order_relaxed
            ) != 1) {
            result.missing++;
        }
    }

    if (result.consumed != (size_t)total_events) {
        result.errors++;
    }

    /* Throughput. */
    result.throughput =
        result.wall_ms > 0.0
        ? (double)result.consumed /
          (result.wall_ms / 1000.0)
        : 0.0;

    /* Latency statistics. */
    if (measured_latencies > (size_t)total_events) {
        result.errors++;
        measured_latencies = (size_t)total_events;
    }

    if (measured_latencies > 0) {
        qsort(
            latencies,
            measured_latencies,
            sizeof(*latencies),
            compare_uint64
        );

        long double sum = 0.0L;

        for (size_t i = 0; i < measured_latencies; i++) {
            sum += (long double)latencies[i];
        }

        result.average_latency_us =
            (double)(sum / (long double)measured_latencies)
            / 1000.0;

        result.p95_latency_us =
            percentile_us(
                latencies, measured_latencies, 95.0
            );

        result.p99_latency_us =
            percentile_us(
                latencies, measured_latencies, 99.0
            );
    }

    /*
     * Jain's fairness index using each producer's
     * completed event rate.
     */
    double sum_rates = 0.0;
    double sum_squared_rates = 0.0;

    for (int i = 0; i < config.producers; i++) {
        double producer_events =
            (double)atomic_load_explicit(
                &producer_consumed[i],
                memory_order_relaxed
            );

        double rate = producer_time_ms[i] > 0.0
            ? producer_events /
              (producer_time_ms[i] / 1000.0)
            : 0.0;

        sum_rates += rate;
        sum_squared_rates += rate * rate;
    }

    if (sum_squared_rates > 0.0) {
        result.fairness_index =
            (sum_rates * sum_rates) /
            ((double)config.producers * sum_squared_rates);
    }

    /* CPU time. */
    result.cpu_user_ms =
        timeval_ms(cpu_end.ru_utime) -
        timeval_ms(cpu_start.ru_utime);

    result.cpu_system_ms =
        timeval_ms(cpu_end.ru_stime) -
        timeval_ms(cpu_start.ru_stime);

    double cpu_total =
        result.cpu_user_ms + result.cpu_system_ms;

    /*
     * CPU percentage is normalized to one logical CPU.
     * It can exceed 100% when multiple cores are used.
     */
    result.cpu_percent =
        result.wall_ms > 0.0
        ? cpu_total / result.wall_ms * 100.0
        : 0.0;

    free(seen);
    free(latencies);
    free(producer_consumed);
    free(producer_time_ms);

    queue_destroy(&queue);

    return result;
}


/* Print benchmark results. */
static void print_result(
    const char *name,
    BenchmarkConfig config,
    BenchmarkResult result
) {
    printf("\n%s | Producers=%d Consumers=%d\n",
           name, config.producers, config.consumers);

    printf("Wall time       : %.3f ms\n", result.wall_ms);
    printf("Throughput      : %.2f events/sec\n",
           result.throughput);

    printf("Average latency : %.3f us\n",
           result.average_latency_us);

    printf("P95 latency     : %.3f us\n",
           result.p95_latency_us);

    printf("P99 latency     : %.3f us\n",
           result.p99_latency_us);

    printf("Fairness index  : %.4f\n",
           result.fairness_index);

    printf("CPU user time   : %.3f ms\n",
           result.cpu_user_ms);

    printf("CPU system time : %.3f ms\n",
           result.cpu_system_ms);

    printf("CPU utilization : %.2f%% of one CPU\n",
           result.cpu_percent);

    printf("Consumed        : %zu\n", result.consumed);
    printf("Missing         : %zu\n", result.missing);
    printf("Duplicates      : %zu\n", result.duplicates);
    printf("Invalid         : %zu\n", result.invalid);
    printf("Errors          : %zu\n", result.errors);

    if (result.errors == 0 &&
        result.missing == 0 &&
        result.duplicates == 0 &&
        result.invalid == 0) {

        printf("[PASS] Validation passed.\n");
    } else {
        printf("[FAIL] Validation failed.\n");
    }
}


/* Main benchmark. */
int main(void) {
    printf("====================================================\n");
    printf("       QUEUE PERFORMANCE EVALUATION\n");
    printf("====================================================\n");

    printf("Events per producer : %d\n",
           EVENTS_PER_PRODUCER);

    printf("Queue capacity      : %d\n",
           QUEUE_CAPACITY);

    printf("Measured runs       : %d\n",
           BENCHMARK_RUNS);

    printf("Configurations      : %zu\n",
           CONFIG_COUNT);

    size_t total_failures = 0;

    for (size_t c = 0; c < CONFIG_COUNT; c++) {
        BenchmarkConfig config = configurations[c];

        printf("\n\n====================================================\n");

        printf("CONFIGURATION: %d Producers / %d Consumers\n",
               config.producers, config.consumers);

        printf("Total events: %d\n",
               config.producers * EVENTS_PER_PRODUCER);

        printf("====================================================\n");

        for (int run = 1; run <= BENCHMARK_RUNS; run++) {
            printf("\n---------------- RUN %d/%d ----------------\n",
                   run, BENCHMARK_RUNS);

            BenchmarkResult mutex_result;
            BenchmarkResult lockfree_result;

            /* Alternate execution order. */
            if (run % 2 == 1) {
                mutex_result =
                    run_benchmark(0, config);

                lockfree_result =
                    run_benchmark(1, config);
            } else {
                lockfree_result =
                    run_benchmark(1, config);

                mutex_result =
                    run_benchmark(0, config);
            }

            print_result(
                "MUTEX", config, mutex_result
            );

            print_result(
                "LOCK-FREE", config, lockfree_result
            );

            total_failures +=
                mutex_result.errors +
                mutex_result.missing +
                mutex_result.duplicates +
                mutex_result.invalid;

            total_failures +=
                lockfree_result.errors +
                lockfree_result.missing +
                lockfree_result.duplicates +
                lockfree_result.invalid;
        }
    }

    printf("\n====================================================\n");
    printf("FINAL VALIDATION\n");
    printf("====================================================\n");

    printf("Total validation failures: %zu\n",
           total_failures);

    if (total_failures == 0) {
        printf("[PASS] ALL BENCHMARK VALIDATIONS PASSED.\n");
        return EXIT_SUCCESS;
    }

    printf("[FAIL] BENCHMARK VALIDATION FAILED.\n");
    return EXIT_FAILURE;
}
