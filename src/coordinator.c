#define _POSIX_C_SOURCE 200809L

#include "coordinator.h"

#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

static volatile sig_atomic_t g_sig_pipe_wr = -1;

typedef struct {
    IpcContext *ipc;
    int sig_pipe_rd;
    int num_workers;
} StatusThreadArgs;

static void signal_handler(int sig) {
    int saved_errno = errno;
    if (g_sig_pipe_wr != -1) {
        uint8_t byte = (uint8_t)sig;
        ssize_t r = write((int)g_sig_pipe_wr, &byte, 1);
        (void)r;
    }
    errno = saved_errno;
}

void coordinator_request_shutdown(void) {
    if (g_sig_pipe_wr != -1) {
        uint8_t byte = (uint8_t)SIGTERM;
        ssize_t r = write((int)g_sig_pipe_wr, &byte, 1);
        (void)r;
    }
}

static int install_signal_handlers(void) {
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = signal_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART;

    if (sigaction(SIGINT,  &sa, NULL) == -1) return -1;
    if (sigaction(SIGTERM, &sa, NULL) == -1) return -1;
    if (sigaction(SIGCHLD, &sa, NULL) == -1) return -1;

    struct sigaction ign;
    memset(&ign, 0, sizeof(ign));
    ign.sa_handler = SIG_IGN;
    sigemptyset(&ign.sa_mask);
    if (sigaction(SIGPIPE, &ign, NULL) == -1) return -1;

    return 0;
}

static void restore_default_signals(void) {
    struct sigaction dfl;
    memset(&dfl, 0, sizeof(dfl));
    dfl.sa_handler = SIG_DFL;
    sigemptyset(&dfl.sa_mask);

    sigaction(SIGINT,  &dfl, NULL);
    sigaction(SIGTERM, &dfl, NULL);
    sigaction(SIGCHLD, &dfl, NULL);
    sigaction(SIGPIPE, &dfl, NULL);
}

static void broadcast_shutdown(IpcContext *ipc, int num_workers) {
    pid_t pids[MAX_WORKERS];
    int count = 0;

    if (ipc_shm_lock(ipc) == 0) {
        ipc->shm->shutdown_requested = 1;
        for (int i = 0; i < num_workers; i++) {
            WorkerSlot *w = &ipc->shm->workers[i];
            if (w->pid > 0 &&
                (w->state == WORKER_STARTING || w->state == WORKER_RUNNING)) {
                pids[count++] = w->pid;
            }
        }
        ipc_shm_unlock(ipc);
    }

    for (int i = 0; i < count; i++) {
        kill(pids[i], SIGTERM);
    }
}

static int reap_children(IpcContext *ipc, int num_workers) {
    int reaped = 0;
    int status = 0;
    pid_t pid;

    while ((pid = waitpid(-1, &status, WNOHANG)) > 0) {
        reaped++;
        if (ipc_shm_lock(ipc) == 0) {
            for (int i = 0; i < num_workers; i++) {
                WorkerSlot *w = &ipc->shm->workers[i];
                if (w->pid == pid) {
                    if (WIFSIGNALED(status)) {
                        int sig = WTERMSIG(status);
                        w->state = WORKER_CRASHED;
                        w->exit_signal = sig;
                        snprintf(w->last_message, sizeof(w->last_message),
                                 "CAIDO por senal %d (PID %d)", sig, (int)pid);
                    } else if (WIFEXITED(status)) {
                        int code = WEXITSTATUS(status);
                        w->state = (code == 0) ? WORKER_FINISHED : WORKER_ERROR;
                        snprintf(w->last_message, sizeof(w->last_message),
                                 "Finalizado (codigo %d)", code);
                    }
                    break;
                }
            }
            ipc_shm_unlock(ipc);
        }
    }
    return reaped;
}

static void *status_thread_fn(void *arg) {
    StatusThreadArgs *st = (StatusThreadArgs *)arg;
    IpcContext *ipc = st->ipc;

    struct pollfd pfds[2];
    pfds[0].fd = ipc->status_pipe[0];
    pfds[0].events = POLLIN;
    pfds[1].fd = st->sig_pipe_rd;
    pfds[1].events = POLLIN;

    int pipe_open = 1;
    int alive_workers = st->num_workers;

    while (alive_workers > 0 || pipe_open) {
        pfds[0].fd = pipe_open ? ipc->status_pipe[0] : -1;

        int ready = poll(pfds, 2, -1);
        if (ready == -1) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }

        /* 1. Mensajes de estado enviados por los trabajadores */
        if (pipe_open && (pfds[0].revents & (POLLIN | POLLHUP))) {
            StatusEvent ev;
            int rc = ipc_recv_status(ipc->status_pipe[0], &ev);
            if (rc == 1) {
                if (ev.worker_id >= 0 && ev.worker_id < st->num_workers) {
                    if (ipc_shm_lock(ipc) == 0) {
                        WorkerSlot *w = &ipc->shm->workers[ev.worker_id];
                        if (w->state != WORKER_CRASHED) {
                            if (ev.type == EVT_STARTED)  w->state = WORKER_RUNNING;
                            if (ev.type == EVT_FINISHED) w->state = WORKER_FINISHED;
                            if (ev.type == EVT_ERROR)    w->state = WORKER_ERROR;
                            snprintf(w->last_message, sizeof(w->last_message),
                                     "%s", ev.message);
                        }
                        ipc_shm_unlock(ipc);
                    }
                }
            } else {
                pipe_open = 0;
            }
        }

        /* 2. Senales asincronas (SIGINT, SIGTERM, SIGCHLD) */
        if (pfds[1].revents & POLLIN) {
            uint8_t sig_buf[32];
            ssize_t n = read(st->sig_pipe_rd, sig_buf, sizeof(sig_buf));
            for (ssize_t i = 0; i < n; i++) {
                int sig = (int)sig_buf[i];
                if (sig == SIGCHLD) {
                    alive_workers -= reap_children(ipc, st->num_workers);
                } else if (sig == SIGINT || sig == SIGTERM) {
                    broadcast_shutdown(ipc, st->num_workers);
                }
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

    int sig_pipe[2];
    if (pipe(sig_pipe) == -1) {
        perror("pipe(sig_pipe)");
        ipc_destroy(&ipc, 1);
        return EXIT_FAILURE;
    }

    int flags = fcntl(sig_pipe[1], F_GETFL, 0);
    if (flags != -1) {
        fcntl(sig_pipe[1], F_SETFL, flags | O_NONBLOCK);
    }
    g_sig_pipe_wr = sig_pipe[1];

    if (install_signal_handlers() != 0) {
        perror("sigaction");
        restore_default_signals();
        g_sig_pipe_wr = -1;
        close(sig_pipe[0]);
        close(sig_pipe[1]);
        ipc_destroy(&ipc, 1);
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
            broadcast_shutdown(&ipc, spawned);
            break;
        }

        if (pid == 0) {
            /* --- PROCESO TRABAJADOR --- */
            close(ipc.status_pipe[0]);
            ipc.status_pipe[0] = -1;
            close(sig_pipe[0]);
            close(sig_pipe[1]);
            g_sig_pipe_wr = -1;
            restore_default_signals();

            /* Notificar inicio por la tuberia de estado */
            StatusEvent ev;
            memset(&ev, 0, sizeof(ev));
            ev.worker_id = i;
            ev.pid = getpid();
            ev.type = EVT_STARTED;
            snprintf(ev.message, sizeof(ev.message),
                     "Procesando %.100s", cfg->files[i]);
            ipc_send_status(ipc.status_pipe[1], &ev);

            int rc = worker_main(i, cfg, &ipc);

            /* Notificar cierre o error por la tuberia de estado */
            ev.type = (rc == 0) ? EVT_FINISHED : EVT_ERROR;
            snprintf(ev.message, sizeof(ev.message), "%s",
                     (rc == 0) ? "Lectura completada" : "Error al procesar archivo");
            ipc_send_status(ipc.status_pipe[1], &ev);

            ipc_destroy(&ipc, 0); /* El hijo nunca llama shm_unlink */
            _exit((rc == 0) ? 0 : 1);
        }

        /* --- PROCESO COORDINADOR --- */
        spawned++;
        if (ipc_shm_lock(&ipc) == 0) {
            ipc.shm->workers[i].pid = pid;
            ipc_shm_unlock(&ipc);
        }
    }

    close(ipc.status_pipe[1]);
    ipc.status_pipe[1] = -1;

    pthread_t status_tid;
    StatusThreadArgs st_args = {
        .ipc = &ipc,
        .sig_pipe_rd = sig_pipe[0],
        .num_workers = spawned
    };

    if (pthread_create(&status_tid, NULL, status_thread_fn, &st_args) != 0) {
        perror("pthread_create(status)");
        broadcast_shutdown(&ipc, spawned);
        while (waitpid(-1, NULL, 0) > 0) { }
        restore_default_signals();
        g_sig_pipe_wr = -1;
        close(sig_pipe[0]);
        close(sig_pipe[1]);
        ipc_destroy(&ipc, 1);
        return EXIT_FAILURE;
    }

    ui_run(cfg, &ipc);

    coordinator_request_shutdown();
    pthread_join(status_tid, NULL);

    while (waitpid(-1, NULL, 0) > 0) { }

    restore_default_signals();
    g_sig_pipe_wr = -1;
    close(sig_pipe[0]);
    close(sig_pipe[1]);
    ipc_destroy(&ipc, 1);

    return EXIT_SUCCESS;
}
