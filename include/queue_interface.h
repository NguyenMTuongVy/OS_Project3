#ifndef QUEUE_INTERFACE_H
#define QUEUE_INTERFACE_H

#include <stddef.h>
#include "telemetry_event.h"

/* Queue operation results */
typedef enum {
    QUEUE_SUCCESS = 0,
    QUEUE_EMPTY,
    QUEUE_FULL,
    QUEUE_ERROR
} QueueStatus;

/* Common queue interface */
typedef struct {
    QueueStatus (*enqueue)(
        void *context,
        const TelemetryEvent *event
    );

    QueueStatus (*dequeue)(
        void *context,
        TelemetryEvent *event
    );

    void (*destroy)(void *context);

} QueueOperations;

/* Generic queue wrapper */
typedef struct {
    void *context;
    const QueueOperations *operations;
} Queue;

QueueStatus queue_enqueue(
    Queue *queue,
    const TelemetryEvent *event
);

QueueStatus queue_dequeue(
    Queue *queue,
    TelemetryEvent *event
);

void queue_destroy(Queue *queue);

#endif
