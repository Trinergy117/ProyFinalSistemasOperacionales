/*
 * tests/bench_worker.c - Banco de pruebas del worker con IPC simulado.
 * Imita la CLI de logpulse (-m lote|vivo -t N archivo) para que scripts/bench_threads.sh
 * funcione igual contra este binario o contra el logpulse integrado.
 * Uso: bench_worker [-m lote] -t N archivo.log
 */
#define _POSIX_C_SOURCE 200809L
#include "coordinator.h"
#include "ipc.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <unistd.h>

int main(int argc, char **argv)
{
    AppConfig cfg;
    memset(&cfg, 0, sizeof cfg);
    cfg.num_threads = DEFAULT_THREADS;
    cfg.num_files = 1;
    int opt;
    while ((opt = getopt(argc, argv, "m:t:")) != -1) {
        if (opt == 't') cfg.num_threads = atoi(optarg);
        else if (opt == 'm') cfg.mode = strcmp(optarg, "vivo") == 0 ? MODE_LIVE : MODE_BATCH;
        else { fprintf(stderr, "uso: %s [-m lote] -t N archivo\n", argv[0]); return 2; }
    }
    if (optind >= argc) { fprintf(stderr, "falta el archivo\n"); return 2; }
    snprintf(cfg.files[0], MAX_PATH_LEN, "%s", argv[optind]);

    IpcContext ipc;
    if (ipc_init(&ipc, 1) != 0) return 1;
    int rc = worker_main(0, &cfg, &ipc);

    const WorkerMetrics *m = &ipc.shm->workers[0].metrics;
    struct rusage ru; getrusage(RUSAGE_SELF, &ru);
    printf("threads=%d total=%lu malformed=%lu 2xx=%lu 3xx=%lu 4xx=%lu 5xx=%lu rps=%.0f vmrss_kb=%lu maxrss_kb=%ld rc=%d\n",
           cfg.num_threads, (unsigned long)m->total_requests, (unsigned long)m->malformed_lines,
           (unsigned long)m->status_2xx, (unsigned long)m->status_3xx, (unsigned long)m->status_4xx,
           (unsigned long)m->status_5xx, m->requests_per_sec, (unsigned long)m->vm_rss_kb, ru.ru_maxrss, rc);
    ipc_destroy(&ipc, 1);
    return rc == 0 ? 0 : 1;
}
