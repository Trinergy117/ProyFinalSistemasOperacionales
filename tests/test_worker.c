/* tests/test_worker.c - Pruebas del pool de hilos (worker.c) con lector simulado */
#define _POSIX_C_SOURCE 200809L
#include "worker.h"
#include "logacc.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static int failures;
#define CHECK(cond, msg) do { if (!(cond)) { \
    fprintf(stderr, "FALLO: %s (%s:%d)\n", msg, __FILE__, __LINE__); failures++; } } while (0)

/* ------------------------------------------------ lector simulado ------- */

typedef struct { unsigned long n; } fake_reader_t;

/* Genera n líneas: cada 10.ª está mal formada; el resto cicla 200/301/404/500. */
static int fake_reader(void *ctx, const worker_sink_t *sink)
{
    fake_reader_t *fr = ctx;
    static const int codes[4] = { 200, 301, 404, 500 };
    char line[160];

    for (unsigned long i = 0; i < fr->n; i++) {
        int len;
        if (i % 10 == 9)
            len = snprintf(line, sizeof line, "BAD LINE %lu", i);
        else
            len = snprintf(line, sizeof line,
                "10.0.0.%lu - - [01/Dec/2026:10:00:00 +0000] \"GET /p%lu HTTP/1.1\" %d 100 \"-\" \"ua\" 12",
                i % 250, i % 1000, codes[i % 4]);
        if (sink->line(sink->ctx, line, (size_t)len) != 0)
            break;
    }
    return 0;
}

/* Lector "infinito": produce hasta que se pida el cierre (simula modo vivo). */
static int endless_reader(void *ctx, const worker_sink_t *sink)
{
    (void)ctx;
    const char *l = "10.1.1.1 - - [01/Dec/2026:10:00:00 +0000] \"GET /x HTTP/1.1\" 200 50 \"-\" \"ua\" 5";
    while (!sink->stopping(sink->ctx)) {
        if (sink->line(sink->ctx, l, strlen(l)) != 0)
            break;
        struct timespec ts = { 0, 20000 };   /* 20 us: solo para limitar el ritmo de la PRUEBA */
        nanosleep(&ts, NULL);
    }
    sink->flush(sink->ctx);
    return 0;
}

/* ------------------------------------------------ publicación ----------- */

typedef struct {
    pthread_mutex_t mu;
    int    calls;
    int    finals;
    WorkerMetrics last;
} pub_state_t;

static void on_publish(void *ctx, const LogAcc *snap, int final)
{
    pub_state_t *ps = ctx;
    pthread_mutex_lock(&ps->mu);
    ps->calls++;
    if (final)
        ps->finals++;
    logacc_snapshot(snap, &ps->last);
    pthread_mutex_unlock(&ps->mu);
}

/* ------------------------------------------------ casos ----------------- */

static void run_exact(int threads, size_t qcap, size_t batch, unsigned long n)
{
    fake_reader_t fr = { n };
    pub_state_t ps;
    memset(&ps, 0, sizeof ps);
    pthread_mutex_init(&ps.mu, NULL);

    worker_cfg_t cfg = {
        .n_threads = threads, .queue_capacity = qcap, .batch_lines = batch,
        .publish_interval_ms = 5,
        .reader = fake_reader, .reader_ctx = &fr,
        .publish = on_publish, .publish_ctx = &ps,
    };
    worker_stats_t st;
    worker_stop_reset();
    int rc = worker_run(&cfg, &st);

    char msg[160];
    snprintf(msg, sizeof msg, "t=%d q=%zu b=%zu: worker_run", threads, qcap, batch);
    CHECK(rc == 0, msg);
    snprintf(msg, sizeof msg, "t=%d q=%zu b=%zu: lines_fed == n", threads, qcap, batch);
    CHECK(st.lines_fed == n, msg);
    snprintf(msg, sizeof msg, "t=%d q=%zu b=%zu: lines_parsed == n (sin pérdidas)", threads, qcap, batch);
    CHECK(st.lines_parsed == n, msg);

    unsigned long bad = n / 10;                /* posiciones 9,19,29,... */
    snprintf(msg, sizeof msg, "t=%d q=%zu b=%zu: una sola publicación final", threads, qcap, batch);
    CHECK(ps.finals == 1, msg);
    snprintf(msg, sizeof msg, "t=%d q=%zu b=%zu: total publicado", threads, qcap, batch);
    CHECK(ps.last.total_requests == n, msg);
    snprintf(msg, sizeof msg, "t=%d q=%zu b=%zu: mal formadas", threads, qcap, batch);
    CHECK(ps.last.malformed_lines == bad, msg);
    snprintf(msg, sizeof msg, "t=%d q=%zu b=%zu: 2xx+3xx+4xx+5xx+malformadas == n", threads, qcap, batch);
    CHECK(ps.last.status_2xx + ps.last.status_3xx + ps.last.status_4xx + ps.last.status_5xx + ps.last.malformed_lines == n, msg);
    pthread_mutex_destroy(&ps.mu);
}

static void *stopper(void *arg)
{
    (void)arg;
    struct timespec ts = { 0, 150 * 1000 * 1000 };   /* 150 ms */
    nanosleep(&ts, NULL);
    worker_request_stop();
    return NULL;
}

static void run_stop(int threads)
{
    pub_state_t ps;
    memset(&ps, 0, sizeof ps);
    pthread_mutex_init(&ps.mu, NULL);

    worker_cfg_t cfg = {
        .n_threads = threads, .queue_capacity = 8, .batch_lines = 1,   /* como el modo vivo */
        .publish_interval_ms = 20,
        .reader = endless_reader,
        .publish = on_publish, .publish_ctx = &ps,
    };
    worker_stats_t st;
    worker_stop_reset();

    pthread_t t;
    pthread_create(&t, NULL, stopper, NULL);
    int rc = worker_run(&cfg, &st);
    pthread_join(t, NULL);

    CHECK(rc == 0, "cierre por stop: worker_run");
    CHECK(st.lines_fed > 0, "cierre por stop: hubo lectura");
    CHECK(st.lines_parsed == st.lines_fed, "cierre por stop: no se pierden líneas encoladas");
    CHECK(ps.calls >= 3, "publicación periódica activa durante la ejecución");
    CHECK(ps.finals == 1, "cierre por stop: publicación final única");
    CHECK(ps.last.total_requests == st.lines_fed, "cierre por stop: métricas finales exactas");
    pthread_mutex_destroy(&ps.mu);
}

static void test_invalid_cfg(void)
{
    fake_reader_t fr = { 10 };
    worker_cfg_t cfg = { .n_threads = 0, .reader = fake_reader, .reader_ctx = &fr };
    CHECK(worker_run(&cfg, NULL) == -1, "n_threads=0 rechazado");
    cfg.n_threads = WORKER_MAX_THREADS + 1;
    CHECK(worker_run(&cfg, NULL) == -1, "n_threads>16 rechazado");
    cfg.n_threads = 2; cfg.reader = NULL;
    CHECK(worker_run(&cfg, NULL) == -1, "sin lector rechazado");
}

int main(void)
{
    test_invalid_cfg();

    static const int threads[] = { 1, 2, 4, 8, 16 };
    for (size_t i = 0; i < sizeof threads / sizeof *threads; i++) {
        run_exact(threads[i], 64, 256, 100000);
        run_exact(threads[i], 1,  1,   5000);     /* cola mínima, lote mínimo */
        run_exact(threads[i], 4,  7,   20000);    /* lote que no divide a n */
    }
    run_exact(4, 64, 256, 0);                     /* archivo vacío */
    run_exact(4, 64, 256, 1);                     /* una sola línea */

    run_stop(1);
    run_stop(4);

    if (failures) {
        fprintf(stderr, "%d prueba(s) fallaron\n", failures);
        return 1;
    }
    puts("test_worker: OK");
    return 0;
}
