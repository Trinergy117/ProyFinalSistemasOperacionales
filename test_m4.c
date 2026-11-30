#define _POSIX_C_SOURCE 200809L

#include "bounded_buffer.h"
#include "coordinator.h"
#include "ipc.h"

#include <assert.h>
#include <pthread.h>
#include <semaphore.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define PRODUCER_ITEMS 2000
#define WORKER_ITEMS 1000

typedef struct {
    BoundedBuffer *buffer;
    int consumer_count;
} ProducerArgs;

typedef struct {
    BoundedBuffer *buffer;
    int *seen;
    int *consumed;
    int item_count;
    pthread_mutex_t *mutex;
} ConsumerArgs;

int ipc_shm_lock(IpcContext *ipc) {
    return sem_wait(&ipc->shm->mutex);
}

int ipc_shm_unlock(IpcContext *ipc) {
    return sem_post(&ipc->shm->mutex);
}

static void *producer(void *arg) {
    ProducerArgs *args = (ProducerArgs *)arg;
    char line[64];

    for (int i = 0; i < PRODUCER_ITEMS; ++i) {
        snprintf(line, sizeof(line), "linea-%d", i);
        assert(bounded_buffer_push(args->buffer, line) == 0);
    }
    for (int i = 0; i < args->consumer_count; ++i) {
        assert(bounded_buffer_push_poison(args->buffer) == 0);
    }
    return NULL;
}

static void *consumer(void *arg) {
    ConsumerArgs *args = (ConsumerArgs *)arg;
    char line[64];
    int result;

    while ((result = bounded_buffer_pop(args->buffer, line,
                                        sizeof(line))) == 0) {
        int index = -1;

        assert(sscanf(line, "linea-%d", &index) == 1);
        assert(index >= 0 && index < args->item_count);
        pthread_mutex_lock(args->mutex);
        assert(args->seen[index] == 0);
        args->seen[index] = 1;
        ++*args->consumed;
        pthread_mutex_unlock(args->mutex);
    }
    assert(result == 2);
    return NULL;
}

static void test_buffer_with_consumers(int consumer_count) {
    BoundedBuffer buffer;
    ProducerArgs producer_args;
    ConsumerArgs consumer_args;
    pthread_t producer_thread;
    pthread_t *consumers;
    pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
    int *seen = calloc(PRODUCER_ITEMS, sizeof(*seen));
    int consumed = 0;

    assert(seen != NULL);
    consumers = calloc((size_t)consumer_count, sizeof(*consumers));
    assert(consumers != NULL);
    assert(bounded_buffer_init(&buffer, 8) == 0);

    producer_args.buffer = &buffer;
    producer_args.consumer_count = consumer_count;
    consumer_args.buffer = &buffer;
    consumer_args.seen = seen;
    consumer_args.consumed = &consumed;
    consumer_args.item_count = PRODUCER_ITEMS;
    consumer_args.mutex = &mutex;

    for (int i = 0; i < consumer_count; ++i) {
        assert(pthread_create(&consumers[i], NULL, consumer,
                              &consumer_args) == 0);
    }
    assert(pthread_create(&producer_thread, NULL, producer,
                          &producer_args) == 0);
    assert(pthread_join(producer_thread, NULL) == 0);
    for (int i = 0; i < consumer_count; ++i) {
        assert(pthread_join(consumers[i], NULL) == 0);
    }

    assert(consumed == PRODUCER_ITEMS);
    for (int i = 0; i < PRODUCER_ITEMS; ++i) {
        assert(seen[i] == 1);
    }

    bounded_buffer_close(&buffer);
    assert(bounded_buffer_push(&buffer, "posterior-al-cierre") == -1);
    bounded_buffer_destroy(&buffer);
    pthread_mutex_destroy(&mutex);
    free(consumers);
    free(seen);
}

static void test_worker_pool(void) {
    char path[] = "/tmp/logpulse-m4-XXXXXX";
    AppConfig config = {0};
    ShmRegion shared = {0};
    IpcContext ipc = {0};
    FILE *file;
    int fd = mkstemp(path);

    assert(fd >= 0);
    file = fdopen(fd, "w");
    assert(file != NULL);
    for (int i = 0; i < WORKER_ITEMS; ++i) {
        assert(fprintf(file, "linea-de-prueba-%d\n", i) > 0);
    }
    assert(fclose(file) == 0);

    assert(sem_init(&shared.mutex, 0, 1) == 0);
    shared.num_workers = 1;
    ipc.shm = &shared;
    config.num_files = 1;
    assert(snprintf(config.files[0], sizeof(config.files[0]), "%s", path) <
           (int)sizeof(config.files[0]));

    for (int thread_count = 1; thread_count <= MAX_THREADS; ++thread_count) {
        config.num_threads = thread_count;
        memset(&shared.workers[0].metrics, 0,
               sizeof(shared.workers[0].metrics));
        assert(worker_main(0, &config, &ipc) == 0);
        assert(shared.workers[0].metrics.total_requests == WORKER_ITEMS);
    }

    config.num_threads = 0;
    assert(worker_main(0, &config, &ipc) == -1);
    config.num_threads = MAX_THREADS + 1;
    assert(worker_main(0, &config, &ipc) == -1);

    assert(sem_destroy(&shared.mutex) == 0);
    assert(unlink(path) == 0);
}

int main(void) {
    BoundedBuffer buffer;
    char line[64];

    for (int consumer_count = 1; consumer_count <= MAX_THREADS;
         ++consumer_count) {
        test_buffer_with_consumers(consumer_count);
    }

    assert(bounded_buffer_init(&buffer, 1) == 0);
    assert(bounded_buffer_push(&buffer, "linea-completa") == 0);
    assert(bounded_buffer_pop(&buffer, line, 4) == -1);
    assert(bounded_buffer_pop(&buffer, line, sizeof(line)) == 0);
    assert(strcmp(line, "linea-completa") == 0);
    bounded_buffer_close(&buffer);
    assert(bounded_buffer_pop(&buffer, line, sizeof(line)) == 1);
    bounded_buffer_destroy(&buffer);

    test_worker_pool();
    puts("M4: buffer, pool (1-16), lector, publicador y cierre OK");
    return 0;
}
