/* tests/ipc_mock.c - IPC mínimo SOLO PARA PRUEBAS (el real es src/ipc.c del Int. 3).
 * Misma firma que include/ipc.h: shm anónima compartida + semáforo POSIX + pipe. */
#define _POSIX_C_SOURCE 200809L
#include "ipc.h"

#include <fcntl.h>
#include <semaphore.h>
#include <string.h>
#include <sys/mman.h>
#include <unistd.h>

int ipc_init(IpcContext *ctx, int num_workers)
{
    memset(ctx, 0, sizeof *ctx);
    ctx->shm = mmap(NULL, sizeof *ctx->shm, PROT_READ | PROT_WRITE,
                    MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (ctx->shm == MAP_FAILED)
        return -1;
    memset(ctx->shm, 0, sizeof *ctx->shm);
    sem_init(&ctx->shm->mutex, 1, 1);
    ctx->shm->num_workers = num_workers;
    if (pipe(ctx->status_pipe) != 0)
        return -1;
    fcntl(ctx->status_pipe[0], F_SETFL, O_NONBLOCK);
    return 0;
}

void ipc_destroy(IpcContext *ctx, int is_owner)
{
    (void)is_owner;
    sem_destroy(&ctx->shm->mutex);
    munmap(ctx->shm, sizeof *ctx->shm);
    close(ctx->status_pipe[0]);
    close(ctx->status_pipe[1]);
}

int ipc_shm_lock(IpcContext *ctx)   { return sem_wait(&ctx->shm->mutex); }
int ipc_shm_unlock(IpcContext *ctx) { return sem_post(&ctx->shm->mutex); }

int ipc_send_status(int fd, const StatusEvent *ev)
{
    return write(fd, ev, sizeof *ev) == (ssize_t)sizeof *ev ? 0 : -1;
}

int ipc_recv_status(int fd, StatusEvent *ev)
{
    return read(fd, ev, sizeof *ev) == (ssize_t)sizeof *ev ? 0 : -1;
}
