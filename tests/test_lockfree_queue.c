
#include <stdio.h>
#include <stdint.h>

#include "lockfree_queue.h"

#define TEST_CAPACITY 3

int main(void) {
    printf("====================================\n");
    printf("       LOCK-FREE QUEUE TEST\n");
    printf("====================================\n");

    Queue queue = lockfree_queue_create(TEST_CAPACITY);

    if (queue.context == NULL) {
        printf("[FAIL] Queue creation failed!\n");
        return 1;
    }

    printf("[PASS] Queue created successfully.\n");

    TelemetryEvent events[4] = {
        {1001, 100, 1, EVENT_CPU_SCHEDULING, 75},
        {1002, 200, 2, EVENT_IO_OPERATION, 50},
        {1003, 300, 3, EVENT_CONTEXT_SWITCH, 30},
        {1004, 400, 4, EVENT_PROCESS_CREATE, 20}
    };

    /* Test enqueue */
    for (int i = 0; i < TEST_CAPACITY; i++) {
        if (queue_enqueue(&queue, &events[i]) != QUEUE_SUCCESS) {
            printf("[FAIL] Enqueue failed!\n");
            queue_destroy(&queue);
            return 1;
        }
    }

    printf("[PASS] Enqueued 3 events successfully.\n");

    /* Test full condition */
    if (queue_enqueue(&queue, &events[3]) != QUEUE_FULL) {
        printf("[FAIL] Queue full condition failed!\n");
        queue_destroy(&queue);
        return 1;
    }

    printf("[PASS] Queue full condition detected.\n");

    /* Test FIFO dequeue */
    for (int i = 0; i < TEST_CAPACITY; i++) {
        TelemetryEvent received;

        if (queue_dequeue(&queue, &received) != QUEUE_SUCCESS) {
            printf("[FAIL] Dequeue failed!\n");
            queue_destroy(&queue);
            return 1;
        }

        if (received.event_id != events[i].event_id) {
            printf("[FAIL] FIFO order incorrect!\n");
            queue_destroy(&queue);
            return 1;
        }

        printf("[PASS] Dequeued Event ID: %llu\n",
               (unsigned long long)received.event_id);
    }

    /* Test empty condition */
    TelemetryEvent received;

    if (queue_dequeue(&queue, &received) != QUEUE_EMPTY) {
        printf("[FAIL] Queue empty condition failed!\n");
        queue_destroy(&queue);
        return 1;
    }

    printf("[PASS] Queue empty condition detected.\n");

    queue_destroy(&queue);

    printf("\nALL LOCK-FREE QUEUE TESTS PASSED!\n");

    return 0;
}
