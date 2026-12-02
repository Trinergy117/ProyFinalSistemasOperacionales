/*
 * worker.c - Orquestador del proceso trabajador: lector + N parseadores +
 *            publicador (Módulo M4)
 *
 * Diseño de sincronización (resumen para el informe):
 *
 *  1. Búfer acotado (bounded_buffer.c): único punto de contacto lector -> parseadores.
 *     Su mutex protege ÚNICAMENTE los índices de la cola.
 *
 *  2. Métricas por hilo: cada parseador escribe en su propio LogAcc, protegido
 *     por un mutex propio ('mu'). Ese mutex solo lo comparte con el publicador
 *     (1 vez por segundo), por lo que casi nunca hay contención y los
 *     parseadores no se bloquean entre sí.
 *
 *  3. Orden de bloqueo: ningún hilo retiene dos mutex a la vez, salvo el
 *     publicador, que toma de a UNO los mutex de los parseadores (lock/merge/unlock).
 *     Al no existir espera circular, no hay deadlock posible.
 *
 *  4. Cierre: lector -> flush -> N píldoras -> join de parseadores -> aviso al
 *     publicador -> join -> publicación final con las métricas completas.
 *
 *  5. Señales: los hilos secundarios bloquean todas las señales, de modo que
 *     SIGINT/SIGTERM se entregan al hilo lector (interrumpe su read/poll con
 *     EINTR) y el manejador solo hace worker_request_stop() (flag atómico).
 */
#define _POSIX_C_SOURCE 200809L
#include "worker.h"
#include "bounded_buffer.h"

#include "coordinator.h"
#include "ipc.h"

#include <errno.h>
#include <poll.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <unistd.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define DEFAULT_QUEUE_CAPACITY   64
#define DEFAULT_BATCH_LINES      256
#define DEFAULT_PUBLISH_MS       1000
#define BATCH_MAX_BYTES          (64u * 1024u)
#define BATCH_INITIAL_BYTES      (16u * 1024u)

/* ---------------------------------------------------------------- stop --- */

static atomic_bool g_stop = false;

void worker_request_stop(void) { atomic_store(&g_stop, true); }
void worker_stop_reset(void)   { atomic_store(&g_stop, false); }

/* --------------------------------------------------------------- tipos --- */

typedef struct {
    pthread_t        tid;
    bounded_buffer_t *bb;
    LogAcc        *m;          /* métricas locales del hilo              */
    pthread_mutex_t  mu;          /* protege 'm' frente al publicador       */
    unsigned long    lines;       /* solo lo escribe este hilo; leído tras join */
} parser_t;

typedef struct {
    pthread_t        tid;
    parser_t        *parsers;
    int              n_parsers;
    unsigned         interval_ms;
    worker_publish_fn publish;
    void            *publish_ctx;
    pthread_mutex_t  mu;          /* protege 'stop'                         */
    pthread_cond_t   cv;          /* despierta al publicador al cerrar      */
    bool             stop;
} publisher_t;

/* Lote en construcción: [size_t len][bytes de la línea]['\0'] repetido. */
typedef struct {
    bounded_buffer_t *bb;
    char   *buf;
    size_t  len, cap;
    size_t  nlines;
    size_t  max_lines;
    unsigned long lines_fed;
    unsigned long batches;
    worker_control_fn control;
    void *control_ctx;
} feeder_t;

/* ------------------------------------------------------ utilidades -------- */

static void add_ms(struct timespec *t, unsigned ms)
{
    t->tv_sec  += ms / 1000;
    t->tv_nsec += (long)(ms % 1000) * 1000000L;
    if (t->tv_nsec >= 1000000000L) {
        t->tv_sec++;
        t->tv_nsec -= 1000000000L;
    }
}

static double now_s(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (double)t.tv_sec + (double)t.tv_nsec / 1e9;
}

/* ------------------------------------------------- hilo parseador -------- */

static void *parser_main(void *arg)
{
    parser_t *p = arg;

    for (;;) {
        bb_item_t it = bb_get(p->bb);
        if (it.data == NULL)            /* píldora venenosa: terminar */
            break;

        const char *q   = it.data;
        const char *end = it.data + it.len;
        unsigned long n = 0;

        pthread_mutex_lock(&p->mu);
        while (q < end) {
            size_t l;
            memcpy(&l, q, sizeof l);
            q += sizeof l;
            logacc_add_line(p->m, q, l);
            q += l + 1;                 /* línea + '\0' */
            n++;
        }
        pthread_mutex_unlock(&p->mu);

        p->lines += n;
        free(it.data);
    }
    return NULL;
}

/* ----------------------------------------------- hilo publicador --------- */

static void publish_snapshot(parser_t *ps, int n, worker_publish_fn fn,
                             void *ctx, int final)
{
    if (!fn)
        return;
    LogAcc *snap = logacc_create();
    if (!snap)
        return;
    for (int i = 0; i < n; i++) {
        /* Un mutex a la vez: lock -> merge -> unlock (sin anidar). */
        pthread_mutex_lock(&ps[i].mu);
        logacc_merge(snap, ps[i].m);
        pthread_mutex_unlock(&ps[i].mu);
    }
    fn(ctx, snap, final);
    logacc_destroy(snap);
}

static void *publisher_main(void *arg)
{
    publisher_t *pub = arg;

    pthread_mutex_lock(&pub->mu);
    while (!pub->stop) {
        struct timespec deadline;
        clock_gettime(CLOCK_MONOTONIC, &deadline);
        add_ms(&deadline, pub->interval_ms);

        /* Espera con plazo (no es sleep ni busy-wait): se despierta por
         * timeout (publicar) o por señal de cierre (salir). */
        int rc = 0;
        while (!pub->stop && rc != ETIMEDOUT)
            rc = pthread_cond_timedwait(&pub->cv, &pub->mu, &deadline);
        if (pub->stop)
            break;

        pthread_mutex_unlock(&pub->mu);
        publish_snapshot(pub->parsers, pub->n_parsers, pub->publish,
                         pub->publish_ctx, 0);
        pthread_mutex_lock(&pub->mu);
    }
    pthread_mutex_unlock(&pub->mu);
    return NULL;
}

/* ------------------------------------------- sink del lector (productor) -- */

static void feeder_flush(void *ctx)
{
    feeder_t *f = ctx;
    if (f->nlines == 0)
        return;

    bb_item_t it = { f->buf, f->len };
    bb_put(f->bb, it);                  /* bloquea si el búfer está lleno */
    f->batches++;

    f->buf = NULL;
    f->len = f->nlines = 0;
    f->cap = 0;
}

/* Devuelve 1 si hay que detenerse. Si está en pausa, envía lo pendiente y espera
 * (poll con plazo de 100 ms: no es espera activa, y una señal lo interrumpe). */
static int feeder_check(feeder_t *f)
{
    if (atomic_load(&g_stop))
        return 1;
    if (!f->control)
        return 0;

    int c = f->control(f->control_ctx);
    if (c & WORKER_CTL_STOP)
        return 1;
    if (c & WORKER_CTL_PAUSE) {
        feeder_flush(f);                 /* que los parseadores terminen lo ya leído */
        while (c & WORKER_CTL_PAUSE) {
            poll(NULL, 0, 100);
            if (atomic_load(&g_stop))
                return 1;
            c = f->control(f->control_ctx);
            if (c & WORKER_CTL_STOP)
                return 1;
        }
    }
    return 0;
}

static int feeder_line(void *ctx, const char *line, size_t len)
{
    feeder_t *f = ctx;

    if (feeder_check(f))
        return -1;

    size_t need = sizeof len + len + 1;
    if (f->buf == NULL) {
        f->cap = need > BATCH_INITIAL_BYTES ? need : BATCH_INITIAL_BYTES;
        f->buf = malloc(f->cap);
        if (!f->buf) {
            f->cap = 0;
            return -1;
        }
    } else if (f->len + need > f->cap) {
        size_t ncap = f->cap * 2;
        while (ncap < f->len + need)
            ncap *= 2;
        char *nb = realloc(f->buf, ncap);
        if (!nb)
            return -1;
        f->buf = nb;
        f->cap = ncap;
    }

    memcpy(f->buf + f->len, &len, sizeof len);
    memcpy(f->buf + f->len + sizeof len, line, len);
    f->buf[f->len + sizeof len + len] = '\0';
    f->len += need;
    f->nlines++;
    f->lines_fed++;

    if (f->nlines >= f->max_lines || f->len >= BATCH_MAX_BYTES)
        feeder_flush(f);
    return 0;
}

static int feeder_stopping(void *ctx)
{
    feeder_t *f = ctx;
    if (atomic_load(&g_stop))
        return 1;
    return f->control && (f->control(f->control_ctx) & WORKER_CTL_STOP);
}

/* ---------------------------------------------------------- worker_run --- */

int worker_run(const worker_cfg_t *cfg, worker_stats_t *stats)
{
    if (!cfg || !cfg->reader ||
        cfg->n_threads < WORKER_MIN_THREADS || cfg->n_threads > WORKER_MAX_THREADS)
        return -1;

    const int    n     = cfg->n_threads;
    const size_t qcap  = cfg->queue_capacity ? cfg->queue_capacity : DEFAULT_QUEUE_CAPACITY;
    const size_t bsize = cfg->batch_lines    ? cfg->batch_lines    : DEFAULT_BATCH_LINES;
    const double t0    = now_s();
    int rc = -1;
    int n_init = 0;

    worker_stats_t st;
    memset(&st, 0, sizeof st);

    bounded_buffer_t *bb = bb_create(qcap);
    parser_t *ps = calloc((size_t)n, sizeof *ps);
    publisher_t pub;
    memset(&pub, 0, sizeof pub);
    if (!bb || !ps)
        goto cleanup_basic;

    /* Inicializar métricas locales y mutex de cada parseador. */
    for (; n_init < n; n_init++) {
        ps[n_init].bb = bb;
        ps[n_init].m  = logacc_create();
        if (!ps[n_init].m || pthread_mutex_init(&ps[n_init].mu, NULL) != 0) {
            if (ps[n_init].m)
                logacc_destroy(ps[n_init].m);
            break;
        }
    }
    if (n_init != n)
        goto cleanup_locals;

    /* Bloquear señales en los hilos hijos: las recibe el hilo lector. */
    sigset_t all, old;
    sigfillset(&all);
    pthread_sigmask(SIG_BLOCK, &all, &old);

    int n_started = 0;
    for (; n_started < n; n_started++)
        if (pthread_create(&ps[n_started].tid, NULL, parser_main, &ps[n_started]) != 0)
            break;

    bool pub_started = false;
    bool pub_sync    = false;
    if (n_started == n) {
        pthread_condattr_t ca;
        pthread_condattr_init(&ca);
        pthread_condattr_setclock(&ca, CLOCK_MONOTONIC);
        pub.parsers     = ps;
        pub.n_parsers   = n;
        pub.interval_ms = cfg->publish_interval_ms ? cfg->publish_interval_ms
                                                    : DEFAULT_PUBLISH_MS;
        pub.publish     = cfg->publish;
        pub.publish_ctx = cfg->publish_ctx;
        pub_sync = pthread_mutex_init(&pub.mu, NULL) == 0 &&
                   pthread_cond_init(&pub.cv, &ca) == 0;
        pthread_condattr_destroy(&ca);
        if (pub_sync)
            pub_started = pthread_create(&pub.tid, NULL, publisher_main, &pub) == 0;
    }

    pthread_sigmask(SIG_SETMASK, &old, NULL);   /* el lector sí recibe señales */

    if (n_started == n && pub_started) {
        /* ---- el hilo actual hace de LECTOR / productor ---- */
        feeder_t f;
        memset(&f, 0, sizeof f);
        f.bb        = bb;
        f.max_lines = bsize;
        f.control     = cfg->control;
        f.control_ctx = cfg->control_ctx;

        worker_sink_t sink = {
            .ctx = &f, .line = feeder_line,
            .flush = feeder_flush, .stopping = feeder_stopping,
        };
        st.reader_rc = cfg->reader(cfg->reader_ctx, &sink);
        feeder_flush(&f);               /* lote parcial pendiente */
        free(f.buf);                    /* (solo si un malloc/realloc falló) */
        st.lines_fed = f.lines_fed;
        st.batches   = f.batches;
        rc = 0;
    }

    /* ---- cierre ordenado ---- */
    if (n_started > 0) {
        bb_put_pills(bb, (size_t)n_started);          /* una píldora por parseador */
        for (int i = 0; i < n_started; i++)
            pthread_join(ps[i].tid, NULL);
    }
    if (pub_started) {
        pthread_mutex_lock(&pub.mu);
        pub.stop = true;
        pthread_cond_signal(&pub.cv);
        pthread_mutex_unlock(&pub.mu);
        pthread_join(pub.tid, NULL);
    }
    if (pub_sync) {
        pthread_cond_destroy(&pub.cv);
        pthread_mutex_destroy(&pub.mu);
    }

    if (rc == 0) {
        for (int i = 0; i < n; i++)
            st.lines_parsed += ps[i].lines;
        publish_snapshot(ps, n, cfg->publish, cfg->publish_ctx, 1);  /* final */
    }

    {
        bb_stats_t bs;
        bb_get_stats(bb, &bs);
        st.put_waits = bs.put_waits;
        st.get_waits = bs.get_waits;
        st.max_depth = bs.max_depth;
    }

cleanup_locals:
    for (int i = 0; i < n_init; i++) {
        pthread_mutex_destroy(&ps[i].mu);
        logacc_destroy(ps[i].m);
    }
cleanup_basic:
    free(ps);
    bb_destroy(bb);

    st.elapsed_s = now_s() - t0;
    if (stats)
        *stats = st;
    return rc;
}

/* ========================================================================
 *  worker_main(): capa que conecta el pipeline con el coordinador (M1/M2)
 * ====================================================================== */

/* Lectores de M3 (Int. 4). Si no están enlazados (símbolos débiles = NULL),
 * se usan los lectores provisionales de abajo. */
extern int reader_batch_run(void *path, const worker_sink_t *sink) __attribute__((weak));
extern int reader_live_run (void *path, const worker_sink_t *sink) __attribute__((weak));

/* Lector provisional (lote y vivo SIN inotify ni rotación). */
static int fallback_reader(const char *path, const worker_sink_t *sink, int live)
{
    FILE *fp = fopen(path, "r");
    if (!fp)
        return -1;

    char *buf = NULL;
    size_t cap = 0;
    int rc = 0;

    for (;;) {
        if (sink->stopping(sink->ctx))
            break;
        off_t pos = ftello(fp);
        ssize_t n = getline(&buf, &cap, fp);
        if (n > 0 && buf[n - 1] == '\n') {
            n--;
            if (sink->line(sink->ctx, buf, (size_t)n) != 0)
                break;
            continue;
        }
        /* EOF (o última línea sin '\n') */
        if (!live) {
            if (n > 0 && sink->line(sink->ctx, buf, (size_t)n) != 0)
                break;
            break;
        }
        if (n > 0)
            fseeko(fp, pos, SEEK_SET);      /* línea incompleta: reintentar entera */
        clearerr(fp);
        sink->flush(sink->ctx);
        poll(NULL, 0, 200);                 /* espera con plazo; una señal la interrumpe */
    }
    free(buf);
    fclose(fp);
    return rc;
}

static int fallback_batch_reader(void *path, const worker_sink_t *s) { return fallback_reader(path, s, 0); }
static int fallback_live_reader (void *path, const worker_sink_t *s) { return fallback_reader(path, s, 1); }

/* ---- contexto de publicación hacia la memoria compartida ---- */
typedef struct {
    IpcContext *ipc;
    int         id;
    double      t_start;
    double      t_prev;
    uint64_t    total_prev;
} wm_ctx_t;

static uint64_t read_vmrss_kb(void)
{
    FILE *fp = fopen("/proc/self/status", "r");
    if (!fp)
        return 0;
    char line[128];
    uint64_t kb = 0;
    while (fgets(line, sizeof line, fp))
        if (strncmp(line, "VmRSS:", 6) == 0) {
            kb = strtoull(line + 6, NULL, 10);
            break;
        }
    fclose(fp);
    return kb;
}

/* Se invoca desde el hilo publicador (cada 1 s) y una vez al final desde el hilo lector. */
static void wm_publish(void *vctx, const LogAcc *snap, int final)
{
    wm_ctx_t *c = vctx;
    WorkerMetrics wm;
    logacc_snapshot(snap, &wm);

    double now = now_s();
    if (final) {
        double el = now - c->t_start;
        wm.requests_per_sec = el > 0 ? (double)wm.total_requests / el : 0.0;
    } else {
        double dt = now - c->t_prev;
        wm.requests_per_sec = dt > 0 ? (double)(wm.total_requests - c->total_prev) / dt : 0.0;
        c->t_prev = now;
        c->total_prev = wm.total_requests;
    }
    wm.vm_rss_kb = read_vmrss_kb();

    /* Sección crítica mínima: solo la copia a la memoria compartida. */
    if (ipc_shm_lock(c->ipc) == 0) {
        c->ipc->shm->workers[c->id].metrics = wm;
        ipc_shm_unlock(c->ipc);
    }
}

/* shutdown_requested / paused viven en memoria compartida: lectura atómica sin semáforo. */
static int wm_control(void *vctx)
{
    wm_ctx_t *c = vctx;
    int r = 0;
    if (__atomic_load_n(&c->ipc->shm->shutdown_requested, __ATOMIC_ACQUIRE))
        r |= WORKER_CTL_STOP;
    if (__atomic_load_n(&c->ipc->shm->paused, __ATOMIC_ACQUIRE))
        r |= WORKER_CTL_PAUSE;
    return r;
}

static void on_term_signal(int sig)
{
    (void)sig;
    worker_request_stop();               /* solo escribe un atomic_bool: async-signal-safe */
}

static void send_event(IpcContext *ipc, int id, StatusEventType type, const char *fmt, ...)
    __attribute__((format(printf, 4, 5)));

static void send_event(IpcContext *ipc, int id, StatusEventType type, const char *fmt, ...)
{
    StatusEvent ev;
    memset(&ev, 0, sizeof ev);
    ev.worker_id = id;
    ev.pid = getpid();
    ev.type = type;
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(ev.message, sizeof ev.message, fmt, ap);
    va_end(ap);
    ipc_send_status(ipc->status_pipe[1], &ev);
}

int worker_main(int worker_id, const AppConfig *cfg, IpcContext *ipc)
{
    if (!cfg || !ipc || !ipc->shm ||
        cfg->num_files < 1 || cfg->num_files > MAX_WORKERS ||
        worker_id < 0 || worker_id >= cfg->num_files ||
        worker_id >= ipc->shm->num_workers ||
        cfg->num_threads < MIN_THREADS || cfg->num_threads > MAX_THREADS ||
        cfg->files[worker_id][0] == '\0')
        return -1;

    /* SIGTERM/SIGINT: cierre ordenado (sin SA_RESTART para interrumpir read/poll). */
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_term_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);

    char path[MAX_PATH_LEN];
    snprintf(path, sizeof path, "%s", cfg->files[worker_id]);
    const int live = (cfg->mode == MODE_LIVE);

    worker_reader_fn reader;
    if (live)
        reader = reader_live_run  ? reader_live_run  : fallback_live_reader;
    else
        reader = reader_batch_run ? reader_batch_run : fallback_batch_reader;

    wm_ctx_t wc = { .ipc = ipc, .id = worker_id };
    wc.t_start = wc.t_prev = now_s();

    worker_cfg_t wcfg = {
        .n_threads           = cfg->num_threads,
        .queue_capacity      = 64,
        .batch_lines         = live ? 1 : 256,   /* vivo: ninguna línea queda esperando lote */
        .publish_interval_ms = 1000,
        .reader              = reader,
        .reader_ctx          = path,
        .publish             = wm_publish,
        .publish_ctx         = &wc,
        .control             = wm_control,
        .control_ctx         = &wc,
    };

    send_event(ipc, worker_id, EVT_STARTED, "%s (%d hilos, modo %s)", path,
               cfg->num_threads, live ? "vivo" : "lote");

    worker_stats_t st;
    int rc = worker_run(&wcfg, &st);

    if (rc != 0 || st.reader_rc != 0) {
        send_event(ipc, worker_id, EVT_ERROR, "error leyendo %s", path);
        return -1;
    }
    send_event(ipc, worker_id, EVT_FINISHED, "%lu lineas en %.2fs", st.lines_parsed, st.elapsed_s);
    return 0;
}
