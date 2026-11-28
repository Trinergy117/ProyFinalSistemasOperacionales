#define _POSIX_C_SOURCE 200809L

#include "coordinator.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

typedef struct {
    IpcContext *ipc;
    int num_workers;
} StatusThreadArgs;

void coordinator_request_shutdown(void) {
    /* Se conectara con el manejo de senales en el siguiente hito */
}

static void *status_thread_fn(void *arg) {
    StatusThreadArgs *st = (StatusThreadArgs *)arg;
    IpcContext *ipc = st->ipc;
    StatusEvent ev;

    while (ipc_recv_status(ipc->status_pipe[0], &ev) == 1) {
        if (ev.worker_id >= 0 && ev.worker_id < st->num_workers) {
            if (ipc_shm_lock(ipc) == 0) {
                WorkerSlot *w = &ipc->shm->workers[ev.worker_id];
                if (ev.type == EVT_STARTED)  w->state = WORKER_RUNNING;
                if (ev.type == EVT_FINISHED) w->state = WORKER_FINISHED;
                if (ev.type == EVT_ERROR)    w->state = WORKER_ERROR;
                snprintf(w->last_message, sizeof(w->last_message),
                         "%s", ev.message);
                ipc_shm_unlock(ipc);
            }
        }
    }
    return NULL;
}

int coordinator_run(const AppConfig *cfg) {
    IpcContext ipc;
    if (ipc_init(&ipc, cfg->num_files) != 0) {
        return EXIT_FAILURE;
    }

    if (ipc_shm_lock(&ipc) == 0) {
        for (int i = 0; i < cfg->num_files; i++) {
            WorkerSlot *w = &ipc.shm->workers[i];
            w->worker_id = i;
            w->state = WORKER_STARTING;
            snprintf(w->filename, sizeof(w->filename), "%s", cfg->files[i]);
            snprintf(w->last_message, sizeof(w->last_message), "Iniciando...");
        }
        ipc_shm_unlock(&ipc);
    }

    int spawned = 0;
    for (int i = 0; i < cfg->num_files; i++) {
        pid_t pid = fork();
        if (pid < 0) {
            perror("fork");
            break;
        }
        if (pid == 0) {
            /* Proceso trabajador */
            close(ipc.status_pipe[0]);
            ipc.status_pipe[0] = -1;

            int rc = worker_main(i, cfg, &ipc);
            ipc_destroy(&ipc, 0); /* El hijo NO ejecuta shm_unlink */
            _exit(rc);
        }

        /* Proceso coordinador */
        spawned++;
        if (ipc_shm_lock(&ipc) == 0) {
            ipc.shm->workers[i].pid = pid;
            ipc_shm_unlock(&ipc);
        }
    }

    /* El coordinador solo lee del pipe */
    close(ipc.status_pipe[1]);
    ipc.status_pipe[1] = -1;

    pthread_t status_tid;
    StatusThreadArgs st_args = {
        .ipc = &ipc,
        .num_workers = spawned
    };

    if (pthread_create(&status_tid, NULL, status_thread_fn, &st_args) != 0) {
        perror("pthread_create(status)");
        while (waitpid(-1, NULL, 0) > 0) { }
        ipc_destroy(&ipc, 1);
        return EXIT_FAILURE;
    }

    ui_run(cfg, &ipc);

    pthread_join(status_tid, NULL);
    while (waitpid(-1, NULL, 0) > 0) { }
    ipc_destroy(&ipc, 1);

    return EXIT_SUCCESS;
}
