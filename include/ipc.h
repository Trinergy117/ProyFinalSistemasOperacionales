#ifndef LOGPULSE_IPC_H
#define LOGPULSE_IPC_H

#include <semaphore.h>
#include <sys/types.h>
#include "config.h"
#include "metrics.h"

typedef enum {
    WORKER_STARTING = 0,
    WORKER_RUNNING  = 1,
    WORKER_FINISHED = 2,
    WORKER_CRASHED  = 3,
    WORKER_ERROR    = 4
} WorkerState;

typedef enum {
    EVT_STARTED  = 0,
    EVT_PROGRESS = 1,
    EVT_FINISHED = 2,
    EVT_ERROR    = 3
} StatusEventType;

/* Tamano < PIPE_BUF (4096 B): garantiza escrituras atomicas en el pipe */
typedef struct {
    int worker_id;
    pid_t pid;
    StatusEventType type;
    char message[MAX_MSG_LEN];
} StatusEvent;

typedef struct {
    int worker_id;
    pid_t pid;
    WorkerState state;
    int exit_signal;
    char filename[MAX_PATH_LEN];
    char last_message[MAX_MSG_LEN];
    WorkerMetrics metrics;
} WorkerSlot;

typedef struct {
    sem_t mutex;                 /* Semaforo POSIX entre procesos (pshared = 1) */
    int shutdown_requested;      /* 1 cuando se solicita cierre limpio */
    int paused;                  /* 1 cuando el usuario pausa con tecla 'p' */
    int num_workers;
    WorkerSlot workers[MAX_WORKERS];
} ShmRegion;

typedef struct {
    char shm_name[64];
    ShmRegion *shm;
    int status_pipe[2];          /* [0] lectura coordinador, [1] escritura hijos */
} IpcContext;

int  ipc_init(IpcContext *ctx, int num_workers);
void ipc_destroy(IpcContext *ctx, int is_owner);

int  ipc_shm_lock(IpcContext *ctx);
int  ipc_shm_unlock(IpcContext *ctx);

int  ipc_send_status(int write_fd, const StatusEvent *ev);
int  ipc_recv_status(int read_fd, StatusEvent *ev);

#endif /* LOGPULSE_IPC_H */
