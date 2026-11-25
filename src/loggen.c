#define _POSIX_C_SOURCE 200809L
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static void imprimir_linea_log(FILE *fp, long idx) {
    const char *ips[] = {
        "192.168.10.24", "10.0.0.15", "172.16.4.88",
        "192.168.1.50", "10.10.20.5", "192.168.50.12"
    };
    const char *solicitudes[] = {
        "GET /api/notas?id=42 HTTP/1.1",
        "GET /index.html HTTP/1.1",
        "POST /login HTTP/1.1",
        "GET /api/cursos?semestre=2026-2 HTTP/1.1",
        "GET /static/app.js HTTP/1.1",
        "GET /api/reportes?formato=csv&anio=2026 HTTP/1.1"
    };
    const int codigos_http[] = {200, 200, 200, 304, 404, 500};
    const int bytes_resp[]   = {1532, 512, 840, 0, 2048, 310};
    const char *agentes[] = {
        "Mozilla/5.0",
        "curl/8.5.0",
        "Mozilla/5.0 (X11; Linux x86_64)"
    };

    size_t n_ips = sizeof(ips) / sizeof(ips[0]);
    size_t n_req = sizeof(solicitudes) / sizeof(solicitudes[0]);
    size_t n_st  = sizeof(codigos_http) / sizeof(codigos_http[0]);
    size_t n_ag  = sizeof(agentes) / sizeof(agentes[0]);

    const char *ip = ips[idx % n_ips];
    const char *req = solicitudes[(idx / 3) % n_req];
    int st_idx = (int)((idx * 7) % (long)n_st);
    int status = codigos_http[st_idx];
    int bytes = bytes_resp[st_idx];
    const char *agent = agentes[idx % n_ag];
    double tiempo_respuesta = 0.005 + ((double)(rand() % 500) / 1000.0);

    if (idx > 0 && (idx % 50000) == 0) {
        fprintf(fp, "%s - LINEA_CORRUPTA_SIN_CAMPOS_COMPLETOS\n", ip);
        return;
    }

    fprintf(fp,
            "%s - - [09/Nov/2026:14:03:51 -0500] \"%s\" %d %d \"%s\" %.3f\n",
            ip, req, status, bytes, agent, tiempo_respuesta);
}

static void rotar_archivo(FILE **fp, const char *ruta) {
    char ruta_rotada[512];
    if (*fp != NULL) {
        fflush(*fp);
        fclose(*fp);
        *fp = NULL;
    }
    snprintf(ruta_rotada, sizeof(ruta_rotada), "%s.1", ruta);
    rename(ruta, ruta_rotada);

    *fp = fopen(ruta, "a");
    if (*fp != NULL) {
        setvbuf(*fp, NULL, _IOLBF, 0);
    }
}

int main(int argc, char *argv[]) {
    long total_lineas = 1000000;
    long tasa_por_seg = 0;
    int rotar_cada = 0;
    const char *ruta_salida = "data/access_1m.log";

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-n") == 0 && i + 1 < argc) {
            total_lineas = atol(argv[++i]);
        } else if (strcmp(argv[i], "-r") == 0 && i + 1 < argc) {
            tasa_por_seg = atol(argv[++i]);
        } else if (strcmp(argv[i], "-o") == 0 && i + 1 < argc) {
            ruta_salida = argv[++i];
        } else if (strcmp(argv[i], "--rotar") == 0) {
            if (i + 1 < argc && argv[i + 1][0] != '-') {
                rotar_cada = atoi(argv[++i]);
            } else {
                rotar_cada = 500;
            }
        }
    }

    if (total_lineas <= 0) {
        fprintf(stderr, "Error: la cantidad de lineas debe ser mayor que 0.\n");
        return 1;
    }

    FILE *fp = fopen(ruta_salida, "w");
    if (!fp) {
        perror("Error al abrir el archivo de salida");
        return 1;
    }
    setvbuf(fp, NULL, _IOLBF, 0);

    srand((unsigned int)time(NULL));

    for (long i = 0; i < total_lineas; i++) {
        if (rotar_cada > 0 && i > 0 && (i % rotar_cada) == 0) {
            rotar_archivo(&fp, ruta_salida);
            if (!fp) {
                perror("Error al reabrir el archivo tras rotar");
                return 1;
            }
        }

        imprimir_linea_log(fp, i);

        if (tasa_por_seg > 0) {
            long ns = 1000000000L / tasa_por_seg;
            if (ns <= 0) ns = 1000L;
            struct timespec ts;
            ts.tv_sec = ns / 1000000000L;
            ts.tv_nsec = ns % 1000000000L;
            nanosleep(&ts, NULL);
        }
    }

    if (fp) {
        fclose(fp);
    }

    printf("Listo: se generaron %ld lineas en %s\n", total_lineas, ruta_salida);
    return 0;
}