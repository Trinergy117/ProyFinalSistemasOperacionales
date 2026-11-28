#ifndef LOGPULSE_CONFIG_H
#define LOGPULSE_CONFIG_H

#define MAX_WORKERS      16
#define MIN_THREADS      1
#define MAX_THREADS      16
#define DEFAULT_THREADS  4
#define MAX_PATH_LEN     256
#define TOP_N            10
#define MAX_IP_LEN       64
#define MAX_URL_LEN      256
#define MAX_MSG_LEN      128

typedef enum {
    MODE_BATCH = 0,
    MODE_LIVE  = 1
} RunMode;

typedef struct {
    RunMode mode;
    int num_threads;
    int num_files;
    char files[MAX_WORKERS][MAX_PATH_LEN];
} AppConfig;

#endif /* LOGPULSE_CONFIG_H */
