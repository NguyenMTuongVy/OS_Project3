  
#include "lockfree_queue.h"

#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#define CACHE_LINE_SIZE 64

typedef struct {
    _Atomic size_t sequence;
    TelemetryEvent event;
} LockFreeCell;

typedef struct {
    LockFreeCell *buffer;
    size_t capacity;

    _Alignas(CACHE_LINE_SIZE)
    _Atomic size_t enqueue_pos;

    _Alignas(CACHE_LINE_SIZE)
    _Atomic size_t dequeue_pos;
} LockFreeQueue;

/*
 * Test-only hook:
 * Called after a producer reserves a queue position,
 * but before it publishes the event.
 *
 * This code is compiled only for test_stalled_producer.
 */
#ifdef LOCKFREE_QUEUE_TEST_HOOK
typedef void (*LockFreeTestHook)(
    const TelemetryEvent *event,
    size_t position
);

static LockFreeTestHook test_hook = NULL;

void lockfree_queue_set_test_hook(LockFreeTestHook hook) {
    test_hook = hook;
}
#endif

static QueueStatus lockfree_enqueue(
    void *context,
    const TelemetryEvent *event
) {
    if (context == NULL || event == NULL) {
        return QUEUE_ERROR;
    }

    LockFreeQueue *queue = (LockFreeQueue *)context;
    LockFreeCell *cell;

    size_t pos = atomic_load_explicit(
        &queue->enqueue_pos,
        memory_order_relaxed
    );

    for (;;) {
        cell = &queue->buffer[pos % queue->capacity];

        size_t seq = atomic_load_explicit(
            &cell->sequence,
            memory_order_acquire
        );

        intptr_t dif = (intptr_t)seq - (intptr_t)pos;

        if (dif == 0) {
            if (atomic_compare_exchange_weak_explicit(
                &queue->enqueue_pos,
                &pos,
                pos + 1,
                memory_order_relaxed,
                memory_order_relaxed
            )) {
                break;
            }
        } else if (dif < 0) {
            return QUEUE_FULL;
        } else {
            pos = atomic_load_explicit(
                &queue->enqueue_pos,
                memory_order_relaxed
            );
        }
    }

#ifdef LOCKFREE_QUEUE_TEST_HOOK
    if (test_hook != NULL) {
        test_hook(event, pos);
    }
#endif

    cell->event = *event;

    atomic_store_explicit(
        &cell->sequence,
        pos + 1,
        memory_order_release
    );

    return QUEUE_SUCCESS;
}

static QueueStatus lockfree_dequeue(
    void *context,
    TelemetryEvent *event
) {
    if (context == NULL || event == NULL) {
        return QUEUE_ERROR;
    }

    LockFreeQueue *queue = (LockFreeQueue *)context;
    LockFreeCell *cell;

    size_t pos = atomic_load_explicit(
        &queue->dequeue_pos,
        memory_order_relaxed
    );

    for (;;) {
        cell = &queue->buffer[pos % queue->capacity];

        size_t seq = atomic_load_explicit(
            &cell->sequence,
            memory_order_acquire
        );

        intptr_t dif = (intptr_t)seq - (intptr_t)(pos + 1);

        if (dif == 0) {
            if (atomic_compare_exchange_weak_explicit(
                &queue->dequeue_pos,
                &pos,
                pos + 1,
                memory_order_relaxed,
                memory_order_relaxed
            )) {
                break;
            }
        } else if (dif < 0) {
            return QUEUE_EMPTY;
        } else {
            pos = atomic_load_explicit(
                &queue->dequeue_pos,
                memory_order_relaxed
            );
        }
    }

    *event = cell->event;

    atomic_store_explicit(
        &cell->sequence,
        pos + queue->capacity,
        memory_order_release
    );

    return QUEUE_SUCCESS;
}

static void lockfree_destroy(void *context) {
    if (context == NULL) {
        return;
    }

    LockFreeQueue *queue = (LockFreeQueue *)context;

    free(queue->buffer);
    free(queue);
}

static const QueueOperations lockfree_operations = {
    .enqueue = lockfree_enqueue,
    .dequeue = lockfree_dequeue,
    .destroy = lockfree_destroy
};

Queue lockfree_queue_create(size_t capacity) {
    Queue result = {
        .context = NULL,
        .operations = &lockfree_operations
    };

    if (capacity == 0 ||
        capacity > SIZE_MAX / sizeof(LockFreeCell)) {
        return result;
    }

    size_t allocation_size =
        ((sizeof(LockFreeQueue) + CACHE_LINE_SIZE - 1)
         / CACHE_LINE_SIZE) * CACHE_LINE_SIZE;

    LockFreeQueue *queue = aligned_alloc(
        CACHE_LINE_SIZE,
        allocation_size
    );

    if (queue == NULL) {
        return result;
    }

    memset(queue, 0, sizeof(LockFreeQueue));

    queue->buffer = calloc(
        capacity,
        sizeof(LockFreeCell)
    );

    if (queue->buffer == NULL) {
        free(queue);
        return result;
    }

    queue->capacity = capacity;

    atomic_init(&queue->enqueue_pos, 0);
    atomic_init(&queue->dequeue_pos, 0);

    for (size_t i = 0; i < capacity; i++) {
        atomic_init(&queue->buffer[i].sequence, i);
    }

    result.context = queue;

    return result;
}


