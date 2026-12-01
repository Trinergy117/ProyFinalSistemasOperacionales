#ifndef LOGPULSE_LOGACC_H
#define LOGPULSE_LOGACC_H

/*
 * logacc.h - Acumulador de métricas de UN hilo parseador (contrato M4 <-> M5)
 *
 * worker.c crea un LogAcc por hilo parseador, así los parseadores no comparten
 * estructuras ni compiten por un mutex global. El publicador fusiona los
 * acumuladores en un snapshot y lo convierte a WorkerMetrics (metrics.h) para
 * copiarlo a la memoria compartida.
 *
 * QUIÉN LO IMPLEMENTA: Integrante 1 (parser.c), sobre sus tablas hash/Top-10.
 * Mientras tanto src/logacc_stub.c ofrece una versión PROVISIONAL (solo conteos
 * 2xx-5xx, bytes y líneas mal formadas, sin Top-10) para poder integrar y
 * medir el sistema completo. Al subir parser.c se quita logacc_stub.c del Makefile.
 *
 * Reglas:
 *  - Un LogAcc nunca lo usan dos hilos a la vez (worker.c lo protege con un
 *    mutex propio por hilo); no necesita ser thread-safe.
 *  - 'line' NO es necesariamente NUL-terminada en el contrato; 'len' es el
 *    largo real. (worker.c sí la entrega terminada en '\0', pero no dependan de ello.)
 *  - Una línea mal formada se cuenta en malformed_lines y NO detiene el procesamiento.
 */

#include <stddef.h>
#include "metrics.h"

typedef struct LogAcc LogAcc;

LogAcc *logacc_create(void);
void    logacc_destroy(LogAcc *acc);

/* Parsea UNA línea (sin '\n') y la acumula. Cuenta en total_requests (incluye mal formadas
 * o solo las bien formadas: lo decide el Int. 1, pero debe ser consistente con malformed_lines). */
void    logacc_add_line(LogAcc *acc, const char *line, size_t len);

/* dst += src (suma contadores y fusiona los Top-N). src no se modifica. */
void    logacc_merge(LogAcc *dst, const LogAcc *src);

/* Vuelca el acumulador a la estructura de la memoria compartida.
 * Debe rellenar todos los campos de WorkerMetrics salvo requests_per_sec y
 * vm_rss_kb, que completa worker.c. */
void    logacc_snapshot(const LogAcc *acc, WorkerMetrics *out);

#endif /* LOGPULSE_LOGACC_H */
