#ifndef LOGPULSE_BOUNDED_BUFFER_H
#define LOGPULSE_BOUNDED_BUFFER_H

#include <pthread.h>
#include <stddef.h>

#define BB_LINE_MAX 1024

typedef struct {
    char *line;
    int poison;
} BoundedBufferItem;

typedef struct {
    BoundedBufferItem *items;
    size_t capacity;
    size_t head;
    size_t tail;
    size_t count;
    int closed;
    pthread_mutex_t mutex;
    pthread_cond_t not_empty;
    pthread_cond_t not_full;
} BoundedBuffer;

int bounded_buffer_init(BoundedBuffer *buffer, size_t capacity);
void bounded_buffer_destroy(BoundedBuffer *buffer);
/* La línea debe caber en el espacio definido. */
int bounded_buffer_push(BoundedBuffer *buffer, const char *line);
/* Se agrega una señal de cierre por cada hilo consumidor. */
int bounded_buffer_push_poison(BoundedBuffer *buffer);
/* Resultado: 0 = línea, 1 = vacío y cerrado, 2 = señal de cierre, -1 = error. */
/* Si el espacio no alcanza, la línea queda en la cola. */
int bounded_buffer_pop(BoundedBuffer *buffer, char *line, size_t line_size);
void bounded_buffer_close(BoundedBuffer *buffer);

#endif /* LOGPULSE_BOUNDED_BUFFER_H */
 