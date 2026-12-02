/*
 * bounded_buffer.h - Búfer circular acotado productor/consumidor (Módulo M4)
 *
 * Cola FIFO de capacidad fija protegida por un mutex y dos variables de
 * condición (not_full / not_empty). No usa espera activa ni sleep():
 *   - bb_put() bloquea mientras la cola esté llena.
 *   - bb_get() bloquea mientras la cola esté vacía.
 *
 * Terminación ordenada ("píldora venenosa"):
 *   Un item con data == NULL es la píldora. El productor, al terminar,
 *   inserta UNA píldora por cada consumidor (bb_put_pills). Cada consumidor
 *   que recibe una píldora deja de consumir y no vuelve a llamar a bb_get().
 *   Como la cola es FIFO, todos los items reales anteriores a las píldoras
 *   se procesan antes de terminar: no se pierde ninguna línea.
 *
 * Propiedad de la memoria:
 *   El productor entrega item.data (reservado con malloc) y el consumidor
 *   que lo recibe es responsable de hacer free().
 */
#ifndef BOUNDED_BUFFER_H
#define BOUNDED_BUFFER_H

#include <stddef.h>

typedef struct bounded_buffer bounded_buffer_t;

typedef struct {
    char  *data;   /* NULL => píldora venenosa */
    size_t len;    /* bytes válidos en data     */
} bb_item_t;

typedef struct {
    unsigned long puts;          /* items insertados (incluye píldoras)             */
    unsigned long gets;          /* items extraídos                                 */
    unsigned long put_waits;     /* veces que un productor tuvo que dormir (lleno)  */
    unsigned long get_waits;     /* veces que un consumidor tuvo que dormir (vacío) */
    size_t        max_depth;     /* máxima ocupación observada                      */
} bb_stats_t;

/* Crea un búfer con 'capacity' (>0) posiciones. Devuelve NULL si falla. */
bounded_buffer_t *bb_create(size_t capacity);

/* Libera el búfer y los items reales que queden. Ningún hilo puede estar
 * bloqueado en él cuando se llama. */
void bb_destroy(bounded_buffer_t *bb);

/* Inserta un item. Bloquea mientras la cola esté llena. */
void bb_put(bounded_buffer_t *bb, bb_item_t item);

/* Inserta n píldoras venenosas (una por consumidor). */
void bb_put_pills(bounded_buffer_t *bb, size_t n);

/* Extrae el item más antiguo. Bloquea mientras la cola esté vacía.
 * Si el resultado tiene data == NULL, es una píldora: el consumidor debe terminar. */
bb_item_t bb_get(bounded_buffer_t *bb);

/* Copia las estadísticas de contención (para el informe). */
void bb_get_stats(bounded_buffer_t *bb, bb_stats_t *out);

#endif /* BOUNDED_BUFFER_H */
