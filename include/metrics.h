#ifndef METRICS_H
#define METRICS_H

#include <stddef.h>

#define MAX_IP_LEN 64
#define MAX_TIME_LEN 64
#define MAX_METHOD_LEN 16
#define MAX_URL_LEN 256
#define MAX_STAT_ITEMS 1024
#define TOP_N 10

typedef struct {
    char ip[MAX_IP_LEN];
    char timestamp[MAX_TIME_LEN];
    char method[MAX_METHOD_LEN];
    char url[MAX_URL_LEN];      /* Sin query string */
    int status_code;
    unsigned long bytes;
    double response_time;       /* En segundos */
    int has_response_time;      /* 1 si tiene tiempo valido al final */
} LogEntry;

typedef struct {
    char key[MAX_URL_LEN];
    unsigned long count;
    double total_latency;
    unsigned long latency_samples;
} StatItem;

typedef struct {
    char key[MAX_URL_LEN];
    unsigned long count;
    double avg_latency;
} TopEntry;

typedef struct {
    unsigned long total_requests;
    unsigned long malformed_lines;
    unsigned long bytes_transferred;
    unsigned long status_2xx;
    unsigned long status_3xx;
    unsigned long status_4xx;
    unsigned long status_5xx;

    StatItem ips[MAX_STAT_ITEMS];
    size_t ip_count;

    StatItem urls[MAX_STAT_ITEMS];
    size_t url_count;
} MetricsAggregator;

int parse_log_line(const char *line, LogEntry *out);
void metrics_init(MetricsAggregator *m);
void metrics_add(MetricsAggregator *m, const LogEntry *entry);
void metrics_get_top_ips(const MetricsAggregator *m, TopEntry out[TOP_N], size_t *out_len);
void metrics_get_top_urls(const MetricsAggregator *m, TopEntry out[TOP_N], size_t *out_len);
void metrics_get_top_slow_urls(const MetricsAggregator *m, TopEntry out[TOP_N], size_t *out_len);

#endif