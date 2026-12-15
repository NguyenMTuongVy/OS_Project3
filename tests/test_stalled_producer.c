
#include "lockfree_queue.h"

#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

/* Same signature as the test-only hook in lockfree_queue.c. */
typedef void (*LockFreeTestHook)(
    const TelemetryEvent *event,
    size_t position
);

extern void lockfree_queue_set_test_hook(LockFreeTestHook hook);

typedef struct {
    Queue *queue;
    TelemetryEvent event;
    QueueStatus result;
} ProducerArgs;

static pthread_mutex_t hook_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t hook_cond = PTHREAD_COND_INITIALIZER;

static bool producer_a_stalled = false;
static bool allow_producer_a_to_continue = false;

static void controlled_test_hook(
    const TelemetryEvent *event,
    size_t position
) {
    if (event == NULL || event->event_id != 100) {
        return;
    }

    pthread_mutex_lock(&hook_mutex);

    printf("[HOOK] Producer A reserved position %zu.\n", position);
    printf("[HOOK] Producer A is paused before publishing event 100.\n");

    producer_a_stalled = true;
    pthread_cond_broadcast(&hook_cond);

    while (!allow_producer_a_to_continue) {
        pthread_cond_wait(&hook_cond, &hook_mutex);
    }

    pthread_mutex_unlock(&hook_mutex);
}

static TelemetryEvent make_event(uint64_t event_id, uint32_t producer_id) {
    TelemetryEvent event;

    memset(&event, 0, sizeof(event));

    event.event_id = event_id;
    event.timestamp_ns = event_id * 1000;
    event.producer_id = producer_id;
    event.event_type = EVENT_CPU_SCHEDULING;
    event.payload = event_id + 5000;

    return event;
}

static void *producer_thread(void *arg) {
    ProducerArgs *args = (ProducerArgs *)arg;

    args->result = args->queue->operations->enqueue(
        args->queue->context,
        &args->event
    );

    return NULL;
}

int main(void) {
    printf("========================================\n");
    printf(" ACTUAL LOCK-FREE QUEUE STALLED-PRODUCER TEST\n");
    printf("========================================\n");

    Queue queue = lockfree_queue_create(4);

    if (queue.context == NULL || queue.operations == NULL) {
        printf("[FAIL] Could not create lock-free queue.\n");
        return 1;
    }

    lockfree_queue_set_test_hook(controlled_test_hook);

    ProducerArgs producer_a = {
        .queue = &queue,
        .event = make_event(100, 1),
        .result = QUEUE_ERROR
    };

    ProducerArgs producer_b = {
        .queue = &queue,
        .event = make_event(200, 2),
        .result = QUEUE_ERROR
    };

    pthread_t thread_a;
    pthread_t thread_b;

    /* Start Producer A. The hook pauses it after reserving position 0. */
    if (pthread_create(&thread_a, NULL, producer_thread, &producer_a) != 0) {
        printf("[FAIL] Could not create Producer A.\n");
        queue.operations->destroy(queue.context);
        return 1;
    }

    pthread_mutex_lock(&hook_mutex);

    while (!producer_a_stalled) {
        pthread_cond_wait(&hook_cond, &hook_mutex);
    }

    pthread_mutex_unlock(&hook_mutex);

    printf("[STEP 1] Producer A has reserved a position but has not published.\n");

    /* Producer B uses the actual lock-free queue implementation. */
    if (pthread_create(&thread_b, NULL, producer_thread, &producer_b) != 0) {
        printf("[FAIL] Could not create Producer B.\n");

        pthread_mutex_lock(&hook_mutex);
        allow_producer_a_to_continue = true;
        pthread_cond_broadcast(&hook_cond);
        pthread_mutex_unlock(&hook_mutex);

        pthread_join(thread_a, NULL);
        queue.operations->destroy(queue.context);
        return 1;
    }

    pthread_join(thread_b, NULL);

    if (producer_b.result != QUEUE_SUCCESS) {
        printf("[FAIL] Producer B enqueue failed: status %d.\n",
               (int)producer_b.result);

        pthread_mutex_lock(&hook_mutex);
        allow_producer_a_to_continue = true;
        pthread_cond_broadcast(&hook_cond);
        pthread_mutex_unlock(&hook_mutex);

        pthread_join(thread_a, NULL);
        queue.operations->destroy(queue.context);
        return 1;
    }

    printf("[STEP 2] Producer B successfully published event 200.\n");

    /* Consumer attempts dequeue while Producer A is still paused. */
    TelemetryEvent received;
    QueueStatus first_result = queue.operations->dequeue(
        queue.context,
        &received
    );

    printf("[STEP 3] Consumer attempts dequeue while Producer A is paused.\n");

    if (first_result != QUEUE_EMPTY) {
        printf("[FAIL] Expected QUEUE_EMPTY, got status %d.\n",
               (int)first_result);

        pthread_mutex_lock(&hook_mutex);
        allow_producer_a_to_continue = true;
        pthread_cond_broadcast(&hook_cond);
        pthread_mutex_unlock(&hook_mutex);

        pthread_join(thread_a, NULL);
        queue.operations->destroy(queue.context);
        return 1;
    }

    printf("[OBSERVED] Consumer returned QUEUE_EMPTY.\n");
    printf("[OBSERVED] Event 200 was published, but position 0 is not ready.\n");

    /* Resume Producer A so it can publish event 100. */
    pthread_mutex_lock(&hook_mutex);
    allow_producer_a_to_continue = true;
    pthread_cond_broadcast(&hook_cond);
    pthread_mutex_unlock(&hook_mutex);

    pthread_join(thread_a, NULL);

    if (producer_a.result != QUEUE_SUCCESS) {
        printf("[FAIL] Producer A enqueue failed: status %d.\n",
               (int)producer_a.result);
        queue.operations->destroy(queue.context);
        return 1;
    }

    printf("[STEP 4] Producer A resumed and published event 100.\n");

    /* Both events should now be available in reservation order. */
    QueueStatus result_a = queue.operations->dequeue(
        queue.context,
        &received
    );

    if (result_a != QUEUE_SUCCESS || received.event_id != 100) {
        printf("[FAIL] Expected event 100 first; status=%d, id=%llu.\n",
               (int)result_a,
               (unsigned long long)received.event_id);
        queue.operations->destroy(queue.context);
        return 1;
    }

    printf("[STEP 5] Consumer dequeued event %llu.\n",
           (unsigned long long)received.event_id);

    QueueStatus result_b = queue.operations->dequeue(
        queue.context,
        &received
    );

    if (result_b != QUEUE_SUCCESS || received.event_id != 200) {
        printf("[FAIL] Expected event 200 second; status=%d, id=%llu.\n",
               (int)result_b,
               (unsigned long long)received.event_id);
        queue.operations->destroy(queue.context);
        return 1;
    }

    printf("[STEP 6] Consumer dequeued event %llu.\n",
           (unsigned long long)received.event_id);

    queue.operations->destroy(queue.context);

    pthread_cond_destroy(&hook_cond);
    pthread_mutex_destroy(&hook_mutex);

    printf("----------------------------------------\n");
    printf("[PASS] ACTUAL LOCK-FREE QUEUE TEST PASSED.\n");
    printf("The stalled producer delayed access to a later\n");
    printf("published event in the real queue implementation.\n");
    printf("========================================\n");

    return 0;
}
