#include "mutex_queue.h"

#include <pthread.h>
#include <stdlib.h>
#include <string.h>

/* Internal Mutex Queue structure */
typedef struct {
    TelemetryEvent *buffer;

    size_t capacity;
    size_t head;
    size_t tail;
    size_t count;

    pthread_mutex_t mutex;
} MutexQueue;

/* Enqueue operation */
static QueueStatus mutex_enqueue(
    void *context,
    const TelemetryEvent *event
) {
    if (context == NULL || event == NULL) {
        return QUEUE_ERROR;
    }

    MutexQueue *queue = (MutexQueue *)context;

    pthread_mutex_lock(&queue->mutex);

    if (queue->count == queue->capacity) {
        pthread_mutex_unlock(&queue->mutex);
        return QUEUE_FULL;
    }

    queue->buffer[queue->tail] = *event;

    queue->tail = (queue->tail + 1) % queue->capacity;
    queue->count++;

    pthread_mutex_unlock(&queue->mutex);

    return QUEUE_SUCCESS;
}

/* Dequeue operation */
static QueueStatus mutex_dequeue(
    void *context,
    TelemetryEvent *event
) {
    if (context == NULL || event == NULL) {
        return QUEUE_ERROR;
    }

    MutexQueue *queue = (MutexQueue *)context;

    pthread_mutex_lock(&queue->mutex);

    if (queue->count == 0) {
        pthread_mutex_unlock(&queue->mutex);
        return QUEUE_EMPTY;
    }

    *event = queue->buffer[queue->head];

    queue->head = (queue->head + 1) % queue->capacity;
    queue->count--;

    pthread_mutex_unlock(&queue->mutex);

    return QUEUE_SUCCESS;
}

/* Destroy operation */
static void mutex_destroy(void *context) {
    if (context == NULL) {
        return;
    }

    MutexQueue *queue = (MutexQueue *)context;

    pthread_mutex_destroy(&queue->mutex);

    free(queue->buffer);
    free(queue);
}

/* Queue operations table */
static const QueueOperations mutex_operations = {
    .enqueue = mutex_enqueue,
    .dequeue = mutex_dequeue,
    .destroy = mutex_destroy
};

/* Public creation function */
Queue mutex_queue_create(size_t capacity) {
    Queue result = {
        .context = NULL,
        .operations = &mutex_operations
    };

    if (capacity == 0) {
        return result;
    }

    MutexQueue *queue = calloc(1, sizeof(MutexQueue));

    if (queue == NULL) {
        return result;
    }

    queue->buffer = calloc(capacity, sizeof(TelemetryEvent));

    if (queue->buffer == NULL) {
        free(queue);
        return result;
    }

    if (pthread_mutex_init(&queue->mutex, NULL) != 0) {
        free(queue->buffer);
        free(queue);
        return result;
    }

    queue->capacity = capacity;

    result.context = queue;

    return result;
}
