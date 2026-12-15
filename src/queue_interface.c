#include "queue_interface.h"

QueueStatus queue_enqueue(
    Queue *queue,
    const TelemetryEvent *event
) {
    if (queue == NULL ||
        queue->operations == NULL ||
        queue->operations->enqueue == NULL ||
        event == NULL) {
        return QUEUE_ERROR;
    }

    return queue->operations->enqueue(
        queue->context,
        event
    );
}

QueueStatus queue_dequeue(
    Queue *queue,
    TelemetryEvent *event
) {
    if (queue == NULL ||
        queue->operations == NULL ||
        queue->operations->dequeue == NULL ||
        event == NULL) {
        return QUEUE_ERROR;
    }

    return queue->operations->dequeue(
        queue->context,
        event
    );
}

void queue_destroy(Queue *queue) {
    if (queue == NULL) {
        return;
    }

    if (queue->operations != NULL &&
        queue->operations->destroy != NULL) {
        queue->operations->destroy(queue->context);
    }

    queue->context = NULL;
    queue->operations = NULL;
}
