#define _POSIX_C_SOURCE 200809L

#include "bounded_buffer.h"
#include "coordinator.h"
#include "ipc.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>

typedef struct {
    WorkerMetrics metrics;
    pthread_mutex_t mutex;
    pthread_cond_t changed;
    int dirty;
    int stop_publisher;
    int publisher_error;
    int parser_error;
    IpcContext *ipc;
    int worker_id;
} WorkerContext;

typedef struct {
    BoundedBuffer *buffer;
    WorkerContext *worker;
} ParserArgs;

typedef struct {
    BoundedBuffer *buffer;
    const char *path;
    size_t poison_count;
    int result;
} ReaderArgs;

static int publish_metrics(WorkerContext *worker,
                           const WorkerMetrics *metrics) {
    IpcContext *ipc = worker->ipc;
    int result = 0;

    if (ipc_shm_lock(ipc) != 0) {
        return -1;
    }

    if (worker->worker_id >= ipc->shm->num_workers) {
        result = -1;
    } else {
        ipc->shm->workers[worker->worker_id].metrics = *metrics;
    }

    if (ipc_shm_unlock(ipc) != 0) {
        result = -1;
    }
    return result;
}

static void *publisher_thread(void *arg) {
    WorkerContext *worker = (WorkerContext *)arg;

    for (;;) {
        WorkerMetrics snapshot;
        int should_publish;
        int stop;

        pthread_mutex_lock(&worker->mutex);
        while (!worker->dirty && !worker->stop_publisher) {
            if (pthread_cond_wait(&worker->changed, &worker->mutex) != 0) {
                worker->publisher_error = 1;
                pthread_mutex_unlock(&worker->mutex);
                return NULL;
            }
        }

        should_publish = worker->dirty;
        snapshot = worker->metrics;
        worker->dirty = 0;
        stop = worker->stop_publisher;
        pthread_mutex_unlock(&worker->mutex);

        if (should_publish && publish_metrics(worker, &snapshot) != 0) {
            worker->publisher_error = 1;
            return NULL;
        }
        if (stop) {
            return NULL;
        }
    }
}

static void *parser_thread(void *arg) {
    ParserArgs *args = (ParserArgs *)arg;
    char line[BB_LINE_MAX];
    int pop_result;

    while ((pop_result = bounded_buffer_pop(args->buffer, line,
                                            sizeof(line))) == 0) {
        pthread_mutex_lock(&args->worker->mutex);
        ++args->worker->metrics.total_requests;
        args->worker->dirty = 1;
        pthread_cond_signal(&args->worker->changed);
        pthread_mutex_unlock(&args->worker->mutex);
    }

    if (pop_result == 2 || pop_result == 1) {
        return NULL;
    }
    if (pop_result < 0) {
        pthread_mutex_lock(&args->worker->mutex);
        args->worker->parser_error = 1;
        pthread_mutex_unlock(&args->worker->mutex);
        bounded_buffer_close(args->buffer);
    }
    return NULL;
}

static void *reader_thread(void *arg) {
    ReaderArgs *reader = (ReaderArgs *)arg;
    FILE *file;
    char *line = NULL;
    size_t line_capacity = 0;

    reader->result = -1;
    file = fopen(reader->path, "r");
    if (file != NULL) {
        reader->result = 0;
        while (getline(&line, &line_capacity, file) != -1) {
            if (bounded_buffer_push(reader->buffer, line) != 0) {
                reader->result = -1;
                break;
            }
        }
        if (ferror(file)) {
            reader->result = -1;
        }
        if (fclose(file) != 0) {
            reader->result = -1;
        }
    }

    free(line);
    for (size_t i = 0; i < reader->poison_count; ++i) {
        if (bounded_buffer_push_poison(reader->buffer) != 0) {
            reader->result = -1;
            bounded_buffer_close(reader->buffer);
            break;
        }
    }
    return NULL;
}

int worker_main(int worker_id, const AppConfig *cfg, IpcContext *ipc) {
    BoundedBuffer buffer;
    WorkerContext worker = {0};
    pthread_t *parsers = NULL;
    ParserArgs *parser_args = NULL;
    pthread_t reader;
    pthread_t publisher;
    ReaderArgs reader_args;
    int parser_count = 0;
    int reader_started = 0;
    int publisher_started = 0;
    int buffer_initialized = 0;
    int worker_mutex_initialized = 0;
    int worker_cond_initialized = 0;
    int result = -1;

    if (cfg == NULL || ipc == NULL || ipc->shm == NULL ||
        cfg->num_files < 1 || cfg->num_files > MAX_WORKERS ||
        worker_id < 0 || worker_id >= cfg->num_files ||
        cfg->num_threads < MIN_THREADS || cfg->num_threads > MAX_THREADS) {
        return -1;
    }

    parsers = calloc((size_t)cfg->num_threads, sizeof(*parsers));
    parser_args = calloc((size_t)cfg->num_threads, sizeof(*parser_args));
    if (parsers == NULL || parser_args == NULL) {
        goto cleanup;
    }

    if (bounded_buffer_init(&buffer, 256) != 0) {
        goto cleanup;
    }
    buffer_initialized = 1;

    if (pthread_mutex_init(&worker.mutex, NULL) != 0) {
        goto cleanup;
    }
    worker_mutex_initialized = 1;
    if (pthread_cond_init(&worker.changed, NULL) != 0) {
        goto cleanup;
    }
    worker_cond_initialized = 1;

    worker.ipc = ipc;
    worker.worker_id = worker_id;
    worker.dirty = 1;

    if (pthread_create(&publisher, NULL, publisher_thread, &worker) != 0) {
        goto cleanup;
    }
    publisher_started = 1;

    for (int i = 0; i < cfg->num_threads; ++i) {
        parser_args[i].buffer = &buffer;
        parser_args[i].worker = &worker;
        if (pthread_create(&parsers[i], NULL, parser_thread,
                           &parser_args[i]) != 0) {
            bounded_buffer_close(&buffer);
            goto cleanup;
        }
        ++parser_count;
    }

    reader_args.buffer = &buffer;
    reader_args.path = cfg->files[worker_id];
    reader_args.poison_count = (size_t)cfg->num_threads;
    reader_args.result = -1;
    if (pthread_create(&reader, NULL, reader_thread, &reader_args) != 0) {
        bounded_buffer_close(&buffer);
        goto cleanup;
    }
    reader_started = 1;
    result = 0;

cleanup:
    if (reader_started && pthread_join(reader, NULL) != 0) {
        result = -1;
    }
    if (buffer_initialized && !reader_started) {
        bounded_buffer_close(&buffer);
    }
    for (int i = 0; i < parser_count; ++i) {
        if (pthread_join(parsers[i], NULL) != 0) {
            result = -1;
        }
    }

    if (publisher_started) {
        pthread_mutex_lock(&worker.mutex);
        worker.stop_publisher = 1;
        pthread_cond_signal(&worker.changed);
        pthread_mutex_unlock(&worker.mutex);
        if (pthread_join(publisher, NULL) != 0) {
            result = -1;
        }
        if (worker.publisher_error) {
            result = -1;
        }
    }
    if (reader_started && reader_args.result != 0) {
        result = -1;
    }
    if (worker.parser_error) {
        result = -1;
    }

    if (buffer_initialized) {
        bounded_buffer_destroy(&buffer);
    }
    if (worker_cond_initialized) {
        pthread_cond_destroy(&worker.changed);
    }
    if (worker_mutex_initialized) {
        pthread_mutex_destroy(&worker.mutex);
    }
    free(parser_args);
    free(parsers);
    return result;
}
