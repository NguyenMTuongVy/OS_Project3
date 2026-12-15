
#include <stdio.h>
#include <inttypes.h>

#include "mutex_queue.h"

int main(void) {
    printf("====================================\n");
    printf("       MUTEX QUEUE TEST\n");
    printf("====================================\n");

    // Create queue with capacity 3
    Queue queue = mutex_queue_create(3);

    if (queue.context == NULL) {
        printf("[FAIL] Queue creation failed!\n");
        return 1;
    }

    printf("[PASS] Queue created successfully.\n");

    // Create test events
    TelemetryEvent events[4] = {
        {1001, 100000, 1, EVENT_CPU_SCHEDULING, 75},
        {1002, 200000, 2, EVENT_IO_OPERATION, 80},
        {1003, 300000, 3, EVENT_CONTEXT_SWITCH, 90},
        {1004, 400000, 4, EVENT_PROCESS_CREATE, 60}
    };

    // Test enqueue
    for (int i = 0; i < 3; i++) {
        if (queue_enqueue(&queue, &events[i]) != QUEUE_SUCCESS) {
            printf("[FAIL] Enqueue event %d failed.\n", i);
            queue_destroy(&queue);
            return 1;
        }
    }

    printf("[PASS] Enqueued 3 events successfully.\n");

    // Test full queue
    if (queue_enqueue(&queue, &events[3]) != QUEUE_FULL) {
        printf("[FAIL] Queue full test failed.\n");
        queue_destroy(&queue);
        return 1;
    }

    printf("[PASS] Queue full condition detected.\n");

    // Test dequeue and FIFO order
    for (int i = 0; i < 3; i++) {
        TelemetryEvent received;

        if (queue_dequeue(&queue, &received) != QUEUE_SUCCESS) {
            printf("[FAIL] Dequeue failed.\n");
            queue_destroy(&queue);
            return 1;
        }

        if (received.event_id != events[i].event_id) {
            printf("[FAIL] FIFO order incorrect.\n");
            queue_destroy(&queue);
            return 1;
        }

        printf("[PASS] Dequeued Event ID: %" PRIu64 "\n",
               received.event_id);
    }

    // Test empty queue
    TelemetryEvent received;

    if (queue_dequeue(&queue, &received) != QUEUE_EMPTY) {
        printf("[FAIL] Queue empty test failed.\n");
        queue_destroy(&queue);
        return 1;
    }

    printf("[PASS] Queue empty condition detected.\n");

    // Destroy queue
    queue_destroy(&queue);

    printf("------------------------------------\n");
    printf("ALL MUTEX QUEUE TESTS PASSED!\n");
    printf("====================================\n");

    return 0;
}
