#define _POSIX_C_SOURCE 200809L

#include "ipc.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

int ipc_init(IpcContext *ctx, int num_workers) {
    if (!ctx || num_workers <= 0 || num_workers > MAX_WORKERS) {
        return -1;
    }

    memset(ctx, 0, sizeof(*ctx));
    ctx->status_pipe[0] = -1;
    ctx->status_pipe[1] = -1;

    snprintf(ctx->shm_name, sizeof(ctx->shm_name),
             "/logpulse_shm_%d", (int)getpid());

    int fd = shm_open(ctx->shm_name, O_CREAT | O_EXCL | O_RDWR, 0600);
    if (fd == -1) {
        perror("shm_open");
        return -1;
    }

    if (ftruncate(fd, (off_t)sizeof(ShmRegion)) == -1) {
        perror("ftruncate");
        close(fd);
        shm_unlink(ctx->shm_name);
        return -1;
    }

    void *addr = mmap(NULL, sizeof(ShmRegion),
                      PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd); /* El mapeo permanece valido tras cerrar el descriptor */

    if (addr == MAP_FAILED) {
        perror("mmap(shm)");
        shm_unlink(ctx->shm_name);
        return -1;
    }

    ctx->shm = (ShmRegion *)addr;
    memset(ctx->shm, 0, sizeof(ShmRegion));
    ctx->shm->num_workers = num_workers;

    /* pshared = 1: obligatorio para compartir el semaforo entre procesos */
    if (sem_init(&ctx->shm->mutex, 1, 1) == -1) {
        perror("sem_init");
        munmap(ctx->shm, sizeof(ShmRegion));
        shm_unlink(ctx->shm_name);
        ctx->shm = NULL;
        return -1;
    }

    if (pipe(ctx->status_pipe) == -1) {
        perror("pipe");
        sem_destroy(&ctx->shm->mutex);
        munmap(ctx->shm, sizeof(ShmRegion));
        shm_unlink(ctx->shm_name);
        ctx->shm = NULL;
        return -1;
    }

    return 0;
}

void ipc_destroy(IpcContext *ctx, int is_owner) {
    if (!ctx) {
        return;
    }

    if (ctx->status_pipe[0] != -1) {
        close(ctx->status_pipe[0]);
        ctx->status_pipe[0] = -1;
    }
    if (ctx->status_pipe[1] != -1) {
        close(ctx->status_pipe[1]);
        ctx->status_pipe[1] = -1;
    }

    if (ctx->shm) {
        if (is_owner) {
            sem_destroy(&ctx->shm->mutex);
        }
        munmap(ctx->shm, sizeof(ShmRegion));
        ctx->shm = NULL;
    }

    if (is_owner && ctx->shm_name[0] != '\0') {
        shm_unlink(ctx->shm_name);
    }
}

int ipc_shm_lock(IpcContext *ctx) {
    if (!ctx || !ctx->shm) {
        return -1;
    }
    while (sem_wait(&ctx->shm->mutex) == -1) {
        if (errno != EINTR) {
            return -1;
        }
    }
    return 0;
}

int ipc_shm_unlock(IpcContext *ctx) {
    if (!ctx || !ctx->shm) {
        return -1;
    }
    return sem_post(&ctx->shm->mutex);
}

int ipc_send_status(int write_fd, const StatusEvent *ev) {
    const unsigned char *buf = (const unsigned char *)ev;
    size_t remaining = sizeof(*ev);

    while (remaining > 0) {
        ssize_t n = write(write_fd, buf, remaining);
        if (n == -1) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        buf += (size_t)n;
        remaining -= (size_t)n;
    }
    return 0;
}

int ipc_recv_status(int read_fd, StatusEvent *ev) {
    unsigned char *buf = (unsigned char *)ev;
    size_t remaining = sizeof(*ev);
    size_t total = 0;

    while (remaining > 0) {
        ssize_t n = read(read_fd, buf + total, remaining);
        if (n == 0) {
            return (total == 0) ? 0 : -1; /* 0 = EOF limpio */
        }
        if (n == -1) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        total += (size_t)n;
        remaining -= (size_t)n;
    }
    return 1;
}
