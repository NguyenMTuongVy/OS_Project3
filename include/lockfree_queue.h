
#ifndef LOCKFREE_QUEUE_H
#define LOCKFREE_QUEUE_H

#include <stddef.h>
#include "queue_interface.h"

/*
 * Create a bounded lock-free MPMC queue.
 *
 * capacity: Maximum number of TelemetryEvent items.
 *
 * Returns:
 *   A Queue object on success.
 *   An invalid Queue (context == NULL) on failure.
 */
Queue lockfree_queue_create(size_t capacity);

#endif
