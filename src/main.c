#define _POSIX_C_SOURCE 200809L

#include "config.h"
#include "coordinator.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static void print_usage(const char *prog) {
    fprintf(stderr,
            "Uso: %s [-m lote|vivo] [-t N] archivo1 [archivo2 ...]\n"
            "  -m modo : 'lote' (defecto) o 'vivo'\n"
            "  -t N    : hilos parseadores por archivo (%d..%d, defecto %d)\n",
            prog, MIN_THREADS, MAX_THREADS, DEFAULT_THREADS);
}

int main(int argc, char *argv[]) {
    AppConfig cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.mode = MODE_BATCH;
    cfg.num_threads = DEFAULT_THREADS;

    int opt;
    while ((opt = getopt(argc, argv, "m:t:h")) != -1) {
        switch (opt) {
            case 'm':
                if (strcmp(optarg, "lote") == 0) {
                    cfg.mode = MODE_BATCH;
                } else if (strcmp(optarg, "vivo") == 0) {
                    cfg.mode = MODE_LIVE;
                } else {
                    fprintf(stderr, "Error: modo invalido '%s'.\n", optarg);
                    print_usage(argv[0]);
                    return EXIT_FAILURE;
                }
                break;
            case 't': {
                char *end = NULL;
                long val = strtol(optarg, &end, 10);
                if (!end || *end != '\0' || val < MIN_THREADS || val > MAX_THREADS) {
                    fprintf(stderr, "Error: -t debe estar entre %d y %d.\n",
                            MIN_THREADS, MAX_THREADS);
                    return EXIT_FAILURE;
                }
                cfg.num_threads = (int)val;
                break;
            }
            case 'h':
            default:
                print_usage(argv[0]);
                return (opt == 'h') ? EXIT_SUCCESS : EXIT_FAILURE;
        }
    }

    if (optind >= argc) {
        fprintf(stderr, "Error: debe indicar al menos un archivo de log.\n");
        print_usage(argv[0]);
        return EXIT_FAILURE;
    }

    for (int i = optind; i < argc; i++) {
        if (cfg.num_files >= MAX_WORKERS) {
            fprintf(stderr, "Error: maximo %d archivos simultaneos.\n", MAX_WORKERS);
            return EXIT_FAILURE;
        }
        snprintf(cfg.files[cfg.num_files], MAX_PATH_LEN, "%s", argv[i]);
        cfg.num_files++;
    }

    return coordinator_run(&cfg);
}
