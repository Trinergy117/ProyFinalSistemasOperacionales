#ifndef LOGPULSE_METRICS_H
#define LOGPULSE_METRICS_H

#include <stdint.h>
#include "config.h"

typedef struct {
    char key[MAX_URL_LEN];
    uint64_t count;
    double avg_latency;
} TopEntry;

typedef struct {
    uint64_t total_requests;
    double requests_per_sec;
    uint64_t status_2xx;
    uint64_t status_3xx;
    uint64_t status_4xx;
    uint64_t status_5xx;
    uint64_t total_bytes;
    uint64_t malformed_lines;
    uint64_t vm_rss_kb;

    TopEntry top_ips[TOP_N];
    TopEntry top_urls[TOP_N];
    TopEntry top_slow_urls[TOP_N];
} WorkerMetrics;

#endif /* LOGPULSE_METRICS_H */
