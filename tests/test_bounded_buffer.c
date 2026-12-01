/* tests/test_bounded_buffer.c - Pruebas del búfer acotado y la píldora venenosa */
#define _POSIX_C_SOURCE 200809L
#include "bounded_buffer.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int failures;
#define CHECK(cond, msg) do { if (!(cond)) { \
    fprintf(stderr, "FALLO: %s (%s:%d)\n", msg, __FILE__, __LINE__); failures++; } } while (0)

static bb_item_t make_item(long v)
{
    char *s = malloc(32);
    int n = snprintf(s, 32, "%ld", v);
    bb_item_t it = { s, (size_t)n };
    return it;
}

/* ---- 1. FIFO en un solo hilo ---- */
static void test_fifo(void)
{
    bounded_buffer_t *bb = bb_create(4);
    CHECK(bb != NULL, "bb_create");
    for (long i = 0; i < 4; i++)
        bb_put(bb, make_item(i));
    for (long i = 0; i < 4; i++) {
        bb_item_t it = bb_get(bb);
        CHECK(it.data && atol(it.data) == i, "orden FIFO");
        free(it.data);
    }
    CHECK(bb_create(0) == NULL, "capacidad 0 debe fallar");
    bb_destroy(bb);
}

/* ---- 3. N productores x M consumidores, checksum y píldoras ---- */
typedef struct {
    bounded_buffer_t *bb;
    int    id;
    long   count;
    long   sum;       /* resultado (consumidor) */
    long   got;
} arg_t;

static void *producer(void *a)
{
    arg_t *x = a;
    for (long i = 1; i <= x->count; i++)
        bb_put(x->bb, make_item(i));
    return NULL;
}

static void *consumer(void *a)
{
    arg_t *x = a;
    for (;;) {
        bb_item_t it = bb_get(x->bb);
        if (!it.data)
            break;                    /* píldora */
        x->sum += atol(it.data);
        x->got++;
        free(it.data);
    }
    return NULL;
}

static void run_mpmc(size_t cap, int np, int nc, long per_prod)
{
    bounded_buffer_t *bb = bb_create(cap);
    pthread_t pt[8], ct[8];
    arg_t pa[8], ca[8];

    for (int i = 0; i < nc; i++) {
        ca[i] = (arg_t){ .bb = bb, .id = i };
        pthread_create(&ct[i], NULL, consumer, &ca[i]);
    }
    for (int i = 0; i < np; i++) {
        pa[i] = (arg_t){ .bb = bb, .id = i, .count = per_prod };
        pthread_create(&pt[i], NULL, producer, &pa[i]);
    }
    for (int i = 0; i < np; i++)
        pthread_join(pt[i], NULL);

    bb_put_pills(bb, (size_t)nc);     /* una por consumidor, tras terminar los productores */
    for (int i = 0; i < nc; i++)
        pthread_join(ct[i], NULL);

    long sum = 0, got = 0;
    for (int i = 0; i < nc; i++) { sum += ca[i].sum; got += ca[i].got; }
    long exp_got = (long)np * per_prod;
    long exp_sum = (long)np * (per_prod * (per_prod + 1) / 2);

    char msg[128];
    snprintf(msg, sizeof msg, "cap=%zu P=%d C=%d: items perdidos/duplicados", cap, np, nc);
    CHECK(got == exp_got, msg);
    snprintf(msg, sizeof msg, "cap=%zu P=%d C=%d: checksum", cap, np, nc);
    CHECK(sum == exp_sum, msg);

    bb_stats_t st;
    bb_get_stats(bb, &st);
    CHECK(st.puts == st.gets, "puts == gets");
    CHECK(st.max_depth <= cap, "ocupación nunca supera la capacidad");
    bb_destroy(bb);
}

int main(void)
{
    test_fifo();
    {
        bounded_buffer_t *bb = bb_create(8);
        for (long i = 0; i < 5; i++)
            bb_put(bb, make_item(i));
        bb_item_t it = bb_get(bb);
        free(it.data);
        bb_destroy(bb);               /* debe liberar los 4 restantes */
    }
    run_mpmc(1,   1, 1, 20000);       /* capacidad mínima: máxima contención */
    run_mpmc(2,   3, 4, 20000);
    run_mpmc(16,  4, 8, 20000);
    run_mpmc(256, 2, 2, 50000);
    run_mpmc(64,  1, 8, 30000);       /* 1 productor, muchos consumidores (caso real) */

    if (failures) {
        fprintf(stderr, "%d prueba(s) fallaron\n", failures);
        return 1;
    }
    puts("test_bounded_buffer: OK");
    return 0;
}
