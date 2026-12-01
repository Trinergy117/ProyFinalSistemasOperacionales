/*
 * logacc_stub.c - IMPLEMENTACIÓN PROVISIONAL de logacc.h (Integrante 1 la reemplaza con parser.c)
 *
 * Solo cuenta: líneas totales, 2xx/3xx/4xx/5xx, bytes y líneas mal formadas.
 * No calcula Top-10 ni latencias. Sirve para integrar y medir el pool de hilos
 * antes de que exista el parseador real. QUITAR del Makefile al subir parser.c.
 *
 * Formato esperado (loggen):
 *   IP - - [fecha] "GET /url HTTP/1.1" 200 1532 "User-Agent" 0.059
 */
#define _POSIX_C_SOURCE 200809L
#include "logacc.h"

#include <stdlib.h>
#include <string.h>

struct LogAcc {
    uint64_t total, malformed, c2, c3, c4, c5, bytes;
};

LogAcc *logacc_create(void) { return calloc(1, sizeof(LogAcc)); }
void logacc_destroy(LogAcc *a) { free(a); }

void logacc_add_line(LogAcc *a, const char *line, size_t len)
{
    a->total++;                                    /* cuenta TODAS las líneas, también las mal formadas */

    const char *end = line + len;
    const char *q1 = memchr(line, '"', len);
    const char *q2 = q1 ? memchr(q1 + 1, '"', (size_t)(end - q1 - 1)) : NULL;
    if (!q2 || q2 + 2 >= end) {
        a->malformed++;
        return;
    }

    char tmp[32];
    size_t rest = (size_t)(end - (q2 + 1));
    if (rest >= sizeof tmp)
        rest = sizeof tmp - 1;
    memcpy(tmp, q2 + 1, rest);
    tmp[rest] = '\0';

    char *p;
    long status = strtol(tmp, &p, 10);
    long bytes  = strtol(p, NULL, 10);
    if (status < 200 || status > 599) {
        a->malformed++;
        return;
    }
    switch (status / 100) {
    case 2: a->c2++; break;
    case 3: a->c3++; break;
    case 4: a->c4++; break;
    default: a->c5++; break;
    }
    a->bytes += (uint64_t)(bytes > 0 ? bytes : 0);
}

void logacc_merge(LogAcc *d, const LogAcc *s)
{
    d->total += s->total;     d->malformed += s->malformed;
    d->c2 += s->c2;           d->c3 += s->c3;
    d->c4 += s->c4;           d->c5 += s->c5;
    d->bytes += s->bytes;
}

void logacc_snapshot(const LogAcc *a, WorkerMetrics *out)
{
    memset(out, 0, sizeof *out);
    out->total_requests  = a->total;
    out->status_2xx      = a->c2;
    out->status_3xx      = a->c3;
    out->status_4xx      = a->c4;
    out->status_5xx      = a->c5;
    out->total_bytes     = a->bytes;
    out->malformed_lines = a->malformed;
}
