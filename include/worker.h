/*
 * worker.h - Orquestador interno del proceso trabajador (Módulo M4)
 *
 * Un proceso trabajador (creado con fork() por el coordinador) procesa UN
 * archivo de log con tres roles de hilos:
 *
 *   [hilo lector]  --lotes de líneas-->  [bounded_buffer]  -->  [N hilos parseadores]
 *                                                                      |
 *                                                          métricas locales por hilo
 *                                                                      |
 *                                         [hilo publicador] --snapshot cada 1 s--> callback (shm)
 *
 *  - El hilo lector es el hilo que llama a worker_run() (llama al reader de M3).
 *  - Cada parseador acumula en SU PROPIO LogAcc (sin contención entre ellos).
 *  - El publicador fusiona las métricas locales en un snapshot y lo entrega
 *    al callback 'publish' (que M2/Int. 3 conecta con la memoria compartida).
 *
 * Contratos con otros módulos:
 *
 *  logacc.h (Int. 1, parser.c): acumulador de métricas por hilo
 *      (logacc_create / destroy / add_line / merge / snapshot).
 *
 *  Lectores (Int. 4): funciones con la firma worker_reader_fn:
 *      int reader_batch_run(void *path, const worker_sink_t *sink);   // reader_batch.c
 *      int reader_live_run (void *path, const worker_sink_t *sink);   // reader_live.c
 *    'path' es el const char * del archivo. Entregan cada línea (sin '\n') con
 *    sink->line(); llaman a sink->flush() justo antes de bloquearse esperando
 *    datos nuevos (modo vivo); terminan cuando sink->line() devuelve != 0,
 *    sink->stopping() devuelve != 0, o en EOF (modo lote). Si Int. 4 todavía
 *    no las ha subido, worker.c usa lectores provisionales internos.
 *
 *  Coordinador (Int. 3): worker_main() (declarada en coordinator.h) es la
 *    capa que conecta este pipeline con IpcContext (shm + pipe de estado).
 */
#ifndef WORKER_H
#define WORKER_H

#include <stddef.h>
#include "logacc.h"

#define WORKER_MIN_THREADS 1
#define WORKER_MAX_THREADS 16

/* Interfaz que el worker ofrece al lector. */
typedef struct {
    void *ctx;
    /* Entrega una línea (sin '\n'). 0 = ok, -1 = hay que detenerse. */
    int  (*line)(void *ctx, const char *line, size_t len);
    /* Envía al búfer el lote parcial. Llamar antes de bloquearse. */
    void (*flush)(void *ctx);
    /* != 0 si se solicitó el cierre (SIGINT/SIGTERM). */
    int  (*stopping)(void *ctx);
} worker_sink_t;

/* Función de lectura (M3). Devuelve 0 si terminó bien, <0 si hubo error. */
typedef int (*worker_reader_fn)(void *reader_ctx, const worker_sink_t *sink);

/* Callback de publicación. 'final' = 1 en la última llamada (métricas finales).
 * Se invoca SIEMPRE desde el hilo publicador (o desde el hilo lector para la final). */
typedef void (*worker_publish_fn)(void *publish_ctx, const LogAcc *snapshot, int final);

/* Valores que devuelve worker_control_fn (se combinan con |). */
#define WORKER_CTL_STOP  1   /* cerrar ordenadamente (shutdown_requested)  */
#define WORKER_CTL_PAUSE 2   /* retener la lectura mientras dure (tecla p) */

/* Consulta barata del estado de control (se invoca por línea desde el lector). */
typedef int (*worker_control_fn)(void *control_ctx);

typedef struct {
    int               n_threads;           /* parseadores, 1..16                   */
    size_t            queue_capacity;      /* lotes en el búfer (0 => 64)          */
    size_t            batch_lines;         /* líneas por lote   (0 => 256; vivo: 1) */
    unsigned          publish_interval_ms; /* 0 => 1000                            */
    worker_reader_fn  reader;
    void             *reader_ctx;
    worker_publish_fn publish;             /* puede ser NULL                       */
    void             *publish_ctx;
    worker_control_fn control;             /* puede ser NULL (sin pausa/parada externa) */
    void             *control_ctx;
} worker_cfg_t;

typedef struct {
    unsigned long lines_fed;      /* líneas entregadas por el lector            */
    unsigned long lines_parsed;   /* líneas procesadas por los parseadores      */
    unsigned long batches;        /* lotes enviados al búfer                    */
    unsigned long put_waits;      /* veces que el lector esperó (búfer lleno)   */
    unsigned long get_waits;      /* veces que un parseador esperó (vacío)      */
    size_t        max_depth;      /* ocupación máxima del búfer                 */
    double        elapsed_s;      /* tiempo total de worker_run()               */
    int           reader_rc;      /* valor devuelto por el lector               */
} worker_stats_t;

/* Ejecuta el pipeline completo y bloquea hasta terminar (EOF o stop).
 * Devuelve 0 si todo salió bien, -1 si falló la configuración o la creación de hilos. */
int worker_run(const worker_cfg_t *cfg, worker_stats_t *stats);

/* Solicita el cierre ordenado. Es async-signal-safe: se puede llamar desde
 * el manejador de SIGINT/SIGTERM del proceso trabajador. */
void worker_request_stop(void);

/* Borra la solicitud de cierre (solo para pruebas con varias ejecuciones). */
void worker_stop_reset(void);

#endif /* WORKER_H */
