#define _POSIX_C_SOURCE 200809L

#include "coordinator.h"

#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

static volatile sig_atomic_t g_worker_stop = 0;

static void worker_sigterm(int sig) {
    (void)sig;
    g_worker_stop = 1;
}

int worker_main(int worker_id, const AppConfig *cfg, IpcContext *ipc) {
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = worker_sigterm;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGTERM, &sa, NULL);

    StatusEvent ev;
    memset(&ev, 0, sizeof(ev));
    ev.worker_id = worker_id;
    ev.pid = getpid();
    ev.type = EVT_STARTED;
    snprintf(ev.message, sizeof(ev.message),
             "Procesando %.100s", cfg->files[worker_id]);
    ipc_send_status(ipc->status_pipe[1], &ev);

    int ticks = (cfg->mode == MODE_LIVE) ? 60 : 5;
    for (int t = 0; t < ticks && !g_worker_stop; t++) {
        if (ipc_shm_lock(ipc) == 0) {
            int stop = ipc->shm->shutdown_requested;
            if (!stop) {
                ipc->shm->workers[worker_id].metrics.total_requests += 1000;
                ipc->shm->workers[worker_id].metrics.status_2xx += 950;
                ipc->shm->workers[worker_id].metrics.status_5xx += 50;
            }
            ipc_shm_unlock(ipc);
            if (stop) break;
        }
        poll(NULL, 0, 500);
    }

    ev.type = EVT_FINISHED;
    snprintf(ev.message, sizeof(ev.message), "Lectura completada");
    ipc_send_status(ipc->status_pipe[1], &ev);
    return 0;
}

int ui_run(const AppConfig *cfg, IpcContext *ipc) {
    (void)cfg;
    printf("[Coordinador PID %d] SHM activa: /dev/shm%s\n",
           (int)getpid(), ipc->shm_name);
    printf("Pruebe en otra terminal: ps -ef --forest | ls /dev/shm | kill -9 <pid>\n\n");

    int running = 1;
    while (running) {
        int active = 0;
        if (ipc_shm_lock(ipc) == 0) {
            int stop = ipc->shm->shutdown_requested;
            for (int i = 0; i < ipc->shm->num_workers; i++) {
                WorkerSlot *w = &ipc->shm->workers[i];
                if (w->state == WORKER_STARTING || w->state == WORKER_RUNNING) {
                    active++;
                }
                printf("[W%d pid=%d st=%d req=%lu msg='%s'] ",
                       i, (int)w->pid, (int)w->state,
                       (unsigned long)w->metrics.total_requests,
                       w->last_message);
            }
            printf("\n");
            fflush(stdout);
            ipc_shm_unlock(ipc);

            if (stop || active == 0) {
                running = 0;
            }
        }
        if (running) {
            poll(NULL, 0, 1000);
        }
    }
    return 0;
}
