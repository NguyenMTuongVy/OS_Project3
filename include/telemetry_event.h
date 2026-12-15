#ifndef TELEMETRY_EVENT_H
#define TELEMETRY_EVENT_H

#include <stdint.h>

typedef enum {
    EVENT_CPU_SCHEDULING = 1,
    EVENT_IO_OPERATION,
    EVENT_CONTEXT_SWITCH,
    EVENT_PROCESS_CREATE,
    EVENT_MEMORY_ACTIVITY
} EventType;

typedef struct {
    uint64_t event_id;
    uint64_t timestamp_ns;
    uint32_t producer_id;
    EventType event_type;
    uint64_t payload;
} TelemetryEvent;

#endif
