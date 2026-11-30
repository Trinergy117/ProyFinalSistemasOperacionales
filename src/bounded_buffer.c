#define _POSIX_C_SOURCE 200809L

#include "bounded_buffer.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int push_item(BoundedBuffer *buffer, char *line, int poison) {
    pthread_mutex_lock(&buffer->mutex);
    while (!buffer->closed && buffer->count == buffer->capacity) {
        pthread_cond_wait(&buffer->not_full, &buffer->mutex);
    }
    if (buffer->closed) {
        pthread_mutex_unlock(&buffer->mutex);
        return -1;
    }

    buffer->items[buffer->tail].line = line;
    buffer->items[buffer->tail].poison = poison;
    buffer->tail = (buffer->tail + 1) % buffer->capacity;
    ++buffer->count;
    pthread_cond_signal(&buffer->not_empty);
    pthread_mutex_unlock(&buffer->mutex);
    return 0;
}

int bounded_buffer_init(BoundedBuffer *buffer, size_t capacity) {
    if (buffer == NULL || capacity == 0) {
        return -1;
    }

    memset(buffer, 0, sizeof(*buffer));
    buffer->items = calloc(capacity, sizeof(*buffer->items));
    if (buffer->items == NULL) {
        return -1;
    }

    if (pthread_mutex_init(&buffer->mutex, NULL) != 0) {
        free(buffer->items);
        buffer->items = NULL;
        return -1;
    }
    if (pthread_cond_init(&buffer->not_empty, NULL) != 0) {
        pthread_mutex_destroy(&buffer->mutex);
        free(buffer->items);
        buffer->items = NULL;
        return -1;
    }
    if (pthread_cond_init(&buffer->not_full, NULL) != 0) {
        pthread_cond_destroy(&buffer->not_empty);
        pthread_mutex_destroy(&buffer->mutex);
        free(buffer->items);
        buffer->items = NULL;
        return -1;
    }

    buffer->capacity = capacity;
    return 0;
}

void bounded_buffer_destroy(BoundedBuffer *buffer) {
    if (buffer == NULL) {
        return;
    }

    pthread_mutex_lock(&buffer->mutex);
    for (size_t i = 0; i < buffer->capacity; ++i) {
        free(buffer->items[i].line);
        buffer->items[i].line = NULL;
    }
    pthread_mutex_unlock(&buffer->mutex);

    pthread_cond_destroy(&buffer->not_empty);
    pthread_cond_destroy(&buffer->not_full);
    pthread_mutex_destroy(&buffer->mutex);
    free(buffer->items);
    memset(buffer, 0, sizeof(*buffer));
}

int bounded_buffer_push(BoundedBuffer *buffer, const char *line) {
    char *copy;

    if (buffer == NULL || line == NULL) {
        return -1;
    }
    if (strlen(line) >= BB_LINE_MAX) {
        return -1;
    }

    copy = strdup(line);
    if (copy == NULL) {
        return -1;
    }

    if (push_item(buffer, copy, 0) != 0) {
        free(copy);
        return -1;
    }
    return 0;
}

int bounded_buffer_push_poison(BoundedBuffer *buffer) {
    if (buffer == NULL) {
        return -1;
    }
    return push_item(buffer, NULL, 1);
}

int bounded_buffer_pop(BoundedBuffer *buffer, char *line, size_t line_size) {
    BoundedBufferItem item;

    if (buffer == NULL || line == NULL || line_size == 0) {
        return -1;
    }

    pthread_mutex_lock(&buffer->mutex);
    while (buffer->count == 0 && !buffer->closed) {
        pthread_cond_wait(&buffer->not_empty, &buffer->mutex);
    }
    if (buffer->count == 0) {
        pthread_mutex_unlock(&buffer->mutex);
        return 1;
    }

    item = buffer->items[buffer->head];
    if (!item.poison && strlen(item.line) + 1 > line_size) {
        pthread_mutex_unlock(&buffer->mutex);
        return -1;
    }
    buffer->items[buffer->head].line = NULL;
    buffer->items[buffer->head].poison = 0;
    buffer->head = (buffer->head + 1) % buffer->capacity;
    --buffer->count;

    if (item.poison) {
        pthread_cond_signal(&buffer->not_full);
        pthread_mutex_unlock(&buffer->mutex);
        return 2;
    }

    memcpy(line, item.line, strlen(item.line) + 1);
    pthread_cond_signal(&buffer->not_full);
    pthread_mutex_unlock(&buffer->mutex);
    free(item.line);
    return 0;
}

void bounded_buffer_close(BoundedBuffer *buffer) {
    if (buffer == NULL) {
        return;
    }

    pthread_mutex_lock(&buffer->mutex);
    buffer->closed = 1;
    pthread_cond_broadcast(&buffer->not_empty);
    pthread_cond_broadcast(&buffer->not_full);
    pthread_mutex_unlock(&buffer->mutex);
}
