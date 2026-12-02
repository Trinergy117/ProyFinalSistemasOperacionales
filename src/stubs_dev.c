#define _POSIX_C_SOURCE 200809L

#include "coordinator.h"

#include <poll.h>
#include <stdio.h>
#include <unistd.h>

/* Interfaz temporal en texto plano hasta integrar src/ui_ncurses.c (Int. 4) */
int ui_run(const AppConfig *cfg, IpcContext *ipc) {
    (void)cfg;
    printf("[Coordinador PID %d] SHM activa: /dev/shm%s\n",
           (int)getpid(), ipc->shm_name);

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
            poll(NULL, 0, 500);
        }
    }
    return 0;
}
