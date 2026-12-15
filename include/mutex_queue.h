#ifndef MUTEX_QUEUE_H
#define MUTEX_QUEUE_H

#include <stddef.h>
#include "queue_interface.h"

/*
 * Create a bounded thread-safe Mutex Queue.
 *
 * capacity: Maximum number of TelemetryEvent items.
 *
 * Returns:
 *   A Queue object on success.
 *   An invalid Queue (context == NULL) on failure.
 */
Queue mutex_queue_create(size_t capacity);

#endif
