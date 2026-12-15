
#include <stdio.h>
#include <stdatomic.h>
#include <stddef.h>

int main(void) {
    _Atomic size_t position;
    _Atomic size_t sequence;

    atomic_init(&position, 0);
    atomic_init(&sequence, 0);

    printf("====================================\n");
    printf(" C11 ATOMIC CAPABILITY TEST\n");
    printf("====================================\n");

    printf("sizeof(size_t): %zu bytes\n", sizeof(size_t));
    printf("sizeof(_Atomic size_t): %zu bytes\n",
           sizeof(_Atomic size_t));

    printf("enqueue/dequeue position atomic lock-free: %s\n",
           atomic_is_lock_free(&position) ? "YES" : "NO");

    printf("cell sequence atomic lock-free: %s\n",
           atomic_is_lock_free(&sequence) ? "YES" : "NO");

    return 0;
}

