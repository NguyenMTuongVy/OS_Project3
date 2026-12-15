
#include <stdio.h>
#include <inttypes.h>

#include "telemetry_event.h"
#include "mutex_queue.h"

int main(void) {
    printf("====================================\n");
    printf("       TELEMETRY QUEUE SYSTEM\n");
    printf("====================================\n");

    // Create Mutex Queue
    Queue queue = mutex_queue_create(3);

    if (queue.context == NULL) {
        printf("[ERROR] Queue creation failed!\n");
        return 1;
    }

    printf("[PASS] Mutex Queue created!\n");

    // Create telemetry events
    TelemetryEvent events[3] = {
        {1001, 123456789, 1, EVENT_CPU_SCHEDULING, 75},
        {1002, 123456790, 2, EVENT_IO_OPERATION, 50},
        {1003, 123456791, 3, EVENT_CONTEXT_SWITCH, 30}
    };

    // Enqueue events
    for (int i = 0; i < 3; i++) {
        QueueStatus status = queue_enqueue(&queue, &events[i]);

        if (status == QUEUE_SUCCESS) {
            printf("[PASS] Enqueued Event ID: %" PRIu64 "\n",
                   events[i].event_id);
        } else {
            printf("[FAIL] Enqueue failed!\n");
        }
    }

    // Dequeue events
    printf("\n--- Processing Events ---\n");

    TelemetryEvent received;

    while (queue_dequeue(&queue, &received) == QUEUE_SUCCESS) {
        printf("Event ID: %" PRIu64
               " | Producer: %u"
               " | Payload: %" PRIu64 "\n",
               received.event_id,
               received.producer_id,
               received.payload);
    }

    printf("\n[PASS] Queue processing completed!\n");

    // Destroy queue
    queue_destroy(&queue);

    printf("[PASS] Queue destroyed successfully!\n");

    return 0;
}
