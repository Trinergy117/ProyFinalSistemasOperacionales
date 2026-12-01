/* tests/test_worker_main.c - worker_main() contra un IPC simulado:
 * métricas en shm, eventos de estado, shutdown_requested, paused y SIGTERM. */
#define _POSIX_C_SOURCE 200809L
#include "coordinator.h"
#include "ipc.h"
#include "worker.h"

#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static int failures;
#define CHECK(cond, msg) do { if (!(cond)) { \
    fprintf(stderr, "FALLO: %s (%s:%d)\n", msg, __FILE__, __LINE__); failures++; } } while (0)

static void wait_ms(long ms) { struct timespec t = { ms / 1000, (ms % 1000) * 1000000L }; nanosleep(&t, NULL); }

static double mono(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec + t.tv_nsec / 1e9; }

/* Archivo con n líneas estilo loggen; cada 10.ª está corrupta. */
static void make_log(const char *path, unsigned long n)
{
    static const int codes[4] = { 200, 301, 404, 500 };
    FILE *fp = fopen(path, "w");
    for (unsigned long i = 0; i < n; i++) {
        if (i % 10 == 9)
            fprintf(fp, "10.0.0.1 - LINEA_CORRUPTA_SIN_CAMPOS_COMPLETOS\n");
        else
            fprintf(fp, "192.168.1.%lu - - [01/Dec/2026:10:00:00 -0500] \"GET /api/x?id=%lu HTTP/1.1\" %d 512 \"curl/8\" 0.%03lu\n",
                    i % 250, i, codes[i % 4], i % 1000);
    }
    fclose(fp);
}

static AppConfig mk_cfg(RunMode mode, int threads, const char *path)
{
    AppConfig c;
    memset(&c, 0, sizeof c);
    c.mode = mode; c.num_threads = threads; c.num_files = 1;
    snprintf(c.files[0], MAX_PATH_LEN, "%s", path);
    return c;
}

/* Lee todos los eventos pendientes; devuelve cuántos y deja primero/último. */
static int drain(IpcContext *ipc, StatusEvent *first, StatusEvent *last)
{
    StatusEvent ev; int n = 0;
    while (ipc_recv_status(ipc->status_pipe[0], &ev) == 0) {
        if (n == 0) *first = ev;
        *last = ev; n++;
    }
    return n;
}

static void test_batch(int threads)
{
    const char *p = "/tmp/lp_batch.log";
    make_log(p, 200000);
    IpcContext ipc; ipc_init(&ipc, 1);
    AppConfig cfg = mk_cfg(MODE_BATCH, threads, p);

    int rc = worker_main(0, &cfg, &ipc);
    WorkerMetrics *m = &ipc.shm->workers[0].metrics;
    StatusEvent f, l; int n = drain(&ipc, &f, &l);

    CHECK(rc == 0, "batch: worker_main devuelve 0");
    CHECK(m->total_requests == 200000, "batch: total en shm exacto");
    CHECK(m->malformed_lines == 20000, "batch: malformadas exactas");
    CHECK(m->status_2xx + m->status_3xx + m->status_4xx + m->status_5xx + m->malformed_lines == 200000,
          "batch: clases + malformadas == total");
    CHECK(m->requests_per_sec > 0, "batch: requests_per_sec calculado");
    CHECK(m->vm_rss_kb > 0, "batch: VmRSS publicado");
    CHECK(n == 2 && f.type == EVT_STARTED && l.type == EVT_FINISHED, "batch: eventos STARTED y FINISHED");
    CHECK(f.pid == getpid(), "batch: evento lleva el pid");
    ipc_destroy(&ipc, 1);
    unlink(p);
}

static void test_errors(void)
{
    IpcContext ipc; ipc_init(&ipc, 1);
    AppConfig cfg = mk_cfg(MODE_BATCH, 2, "/tmp/no_existe_lp.log");
    StatusEvent f, l;

    CHECK(worker_main(0, &cfg, &ipc) == -1, "archivo inexistente => -1");
    int n = drain(&ipc, &f, &l);
    CHECK(n == 2 && l.type == EVT_ERROR, "archivo inexistente => evento EVT_ERROR");

    CHECK(worker_main(3, &cfg, &ipc) == -1, "worker_id fuera de rango => -1");
    cfg.num_threads = 0;
    CHECK(worker_main(0, &cfg, &ipc) == -1, "num_threads=0 => -1");
    cfg.num_threads = 17;
    CHECK(worker_main(0, &cfg, &ipc) == -1, "num_threads=17 => -1");
    CHECK(worker_main(0, NULL, &ipc) == -1, "cfg NULL => -1");
    ipc_destroy(&ipc, 1);
}

typedef struct { IpcContext *ipc; long delay_ms; int *flag; int value; } flip_t;
static void *flipper(void *a)
{
    flip_t *x = a;
    wait_ms(x->delay_ms);
    __atomic_store_n(x->flag, x->value, __ATOMIC_RELEASE);
    return NULL;
}

static void test_shutdown_live(void)
{
    const char *p = "/tmp/lp_live.log";
    make_log(p, 5000);
    IpcContext ipc; ipc_init(&ipc, 1);
    AppConfig cfg = mk_cfg(MODE_LIVE, 4, p);

    flip_t f = { &ipc, 400, &ipc.shm->shutdown_requested, 1 };
    pthread_t t; pthread_create(&t, NULL, flipper, &f);
    double t0 = mono();
    int rc = worker_main(0, &cfg, &ipc);
    double el = mono() - t0;
    pthread_join(t, NULL);

    StatusEvent a, b; drain(&ipc, &a, &b);
    CHECK(rc == 0, "vivo + shutdown_requested: cierre limpio");
    CHECK(el >= 0.35 && el < 2.0, "vivo: sigue vivo hasta pedir cierre y luego termina rápido");
    CHECK(ipc.shm->workers[0].metrics.total_requests == 5000, "vivo: procesó todas las líneas antes de cerrar");
    CHECK(b.type == EVT_FINISHED, "vivo: evento FINISHED");
    ipc_destroy(&ipc, 1);
    unlink(p);
}

static void test_pause(void)
{
    const char *p = "/tmp/lp_pause.log";
    make_log(p, 50000);
    IpcContext ipc; ipc_init(&ipc, 1);
    ipc.shm->paused = 1;
    AppConfig cfg = mk_cfg(MODE_BATCH, 4, p);

    flip_t f = { &ipc, 400, &ipc.shm->paused, 0 };
    pthread_t t; pthread_create(&t, NULL, flipper, &f);
    double t0 = mono();
    int rc = worker_main(0, &cfg, &ipc);
    double el = mono() - t0;
    pthread_join(t, NULL);

    CHECK(rc == 0, "pausa: termina bien");
    CHECK(el >= 0.35, "pausa: nada avanza mientras paused=1");
    CHECK(ipc.shm->workers[0].metrics.total_requests == 50000, "pausa: al reanudar no se pierden líneas");
    ipc_destroy(&ipc, 1);
    unlink(p);
}

static void test_sigterm(void)
{
    const char *p = "/tmp/lp_sig.log";
    make_log(p, 3000);
    IpcContext ipc; ipc_init(&ipc, 1);
    AppConfig cfg = mk_cfg(MODE_LIVE, 4, p);

    pid_t pid = fork();
    if (pid == 0)
        _exit(worker_main(0, &cfg, &ipc) == 0 ? 0 : 3);

    wait_ms(500);
    kill(pid, SIGTERM);
    int st = 0;
    waitpid(pid, &st, 0);

    StatusEvent a, b; drain(&ipc, &a, &b);
    CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0, "SIGTERM: el hijo sale con código 0 (cierre ordenado)");
    CHECK(ipc.shm->workers[0].metrics.total_requests == 3000, "SIGTERM: métricas finales completas en shm");
    CHECK(b.type == EVT_FINISHED, "SIGTERM: evento FINISHED");
    ipc_destroy(&ipc, 1);
    unlink(p);
}

int main(void)
{
    test_errors();
    test_batch(1);
    test_batch(4);
    test_batch(8);
    test_shutdown_live();
    test_pause();
    test_sigterm();
    if (failures) { fprintf(stderr, "%d prueba(s) fallaron\n", failures); return 1; }
    puts("test_worker_main: OK");
    return 0;
}
