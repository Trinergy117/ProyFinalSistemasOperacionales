#ifndef LOGPULSE_COORDINATOR_H
#define LOGPULSE_COORDINATOR_H

#include "config.h"
#include "ipc.h"

/* Punto de entrada del proceso coordinador (M1) */
int coordinator_run(const AppConfig *cfg);

/* Permite que la interfaz (tecla 'q') solicite terminacion ordenada */
void coordinator_request_shutdown(void);

/* Contratos implementados por Int. 2 (worker.c) e Int. 4 (ui_ncurses.c) */
int worker_main(int worker_id, const AppConfig *cfg, IpcContext *ipc);
int ui_run(const AppConfig *cfg, IpcContext *ipc);

#endif /* LOGPULSE_COORDINATOR_H */
