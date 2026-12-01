/* bounded_buffer.c - Implementación del búfer circular acotado (Módulo M4) */
#define _POSIX_C_SOURCE 200809L
#include "bounded_buffer.h"

#include <pthread.h>
#include <stdlib.h>

struct bounded_buffer {
    bb_item_t      *slots;
    size_t          cap;
    size_t          head;     /* próxima posición a leer     */
    size_t          tail;     /* próxima posición a escribir */
    size_t          count;    /* ocupación actual            */
    pthread_mutex_t mu;
    pthread_cond_t  not_full;
    pthread_cond_t  not_empty;
    bb_stats_t      st;
};

bounded_buffer_t *bb_create(size_t capacity)
{
    if (capacity == 0)
        return NULL;

    bounded_buffer_t *bb = calloc(1, sizeof *bb);
    if (!bb)
        return NULL;

    bb->slots = calloc(capacity, sizeof *bb->slots);
    if (!bb->slots) {
        free(bb);
        return NULL;
    }
    bb->cap = capacity;

    if (pthread_mutex_init(&bb->mu, NULL) != 0)
        goto fail_slots;
    if (pthread_cond_init(&bb->not_full, NULL) != 0)
        goto fail_mu;
    if (pthread_cond_init(&bb->not_empty, NULL) != 0)
        goto fail_nf;
    return bb;

fail_nf:
    pthread_cond_destroy(&bb->not_full);
fail_mu:
    pthread_mutex_destroy(&bb->mu);
fail_slots:
    free(bb->slots);
    free(bb);
    return NULL;
}

void bb_destroy(bounded_buffer_t *bb)
{
    if (!bb)
        return;
    /* Items reales que no llegaron a consumirse (p. ej. cierre por error). */
    for (size_t i = 0; i < bb->count; i++)
        free(bb->slots[(bb->head + i) % bb->cap].data);

    pthread_cond_destroy(&bb->not_empty);
    pthread_cond_destroy(&bb->not_full);
    pthread_mutex_destroy(&bb->mu);
    free(bb->slots);
    free(bb);
}

void bb_put(bounded_buffer_t *bb, bb_item_t item)
{
    pthread_mutex_lock(&bb->mu);

    /* while (no if): protege contra despertares espurios y contra otro
     * productor que haya ocupado el hueco antes que nosotros. */
    while (bb->count == bb->cap) {
        bb->st.put_waits++;
        pthread_cond_wait(&bb->not_full, &bb->mu);
    }

    bb->slots[bb->tail] = item;
    bb->tail = (bb->tail + 1) % bb->cap;
    bb->count++;
    bb->st.puts++;
    if (bb->count > bb->st.max_depth)
        bb->st.max_depth = bb->count;

    pthread_mutex_unlock(&bb->mu);
    pthread_cond_signal(&bb->not_empty);
}

void bb_put_pills(bounded_buffer_t *bb, size_t n)
{
    bb_item_t pill = { NULL, 0 };
    for (size_t i = 0; i < n; i++)
        bb_put(bb, pill);
}

bb_item_t bb_get(bounded_buffer_t *bb)
{
    pthread_mutex_lock(&bb->mu);

    while (bb->count == 0) {
        bb->st.get_waits++;
        pthread_cond_wait(&bb->not_empty, &bb->mu);
    }

    bb_item_t item = bb->slots[bb->head];
    bb->slots[bb->head].data = NULL;
    bb->head = (bb->head + 1) % bb->cap;
    bb->count--;
    bb->st.gets++;

    pthread_mutex_unlock(&bb->mu);
    pthread_cond_signal(&bb->not_full);
    return item;
}

void bb_get_stats(bounded_buffer_t *bb, bb_stats_t *out)
{
    pthread_mutex_lock(&bb->mu);
    *out = bb->st;
    pthread_mutex_unlock(&bb->mu);
}
