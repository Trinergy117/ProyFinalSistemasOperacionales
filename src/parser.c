#include "metrics.h"
#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void copiar_url_sin_query(const char *src_start, const char *src_end, char *dst, size_t dst_sz) {
    size_t i = 0;
    while (src_start < src_end && i + 1 < dst_sz) {
        if (*src_start == '?') {
            break;
        }
        dst[i++] = *src_start++;
    }
    dst[i] = '\0';
}

int parse_log_line(const char *line, LogEntry *out) {
    if (!line || !out) {
        return -1;
    }
    memset(out, 0, sizeof(*out));

    /* 1. IP */
    const char *p = line;
    while (*p && isspace((unsigned char)*p)) {
        p++;
    }
    size_t ip_len = 0;
    while (*p && !isspace((unsigned char)*p) && ip_len + 1 < MAX_IP_LEN) {
        out->ip[ip_len++] = *p++;
    }
    out->ip[ip_len] = '\0';
    if (ip_len == 0) {
        return -1;
    }

    /* 2. Fecha y hora entre '[' y ']' */
    const char *open_br = strchr(p, '[');
    const char *close_br = open_br ? strchr(open_br + 1, ']') : NULL;
    if (!open_br || !close_br || close_br <= open_br + 1) {
        return -1;
    }
    size_t ts_len = (size_t)(close_br - (open_br + 1));
    if (ts_len >= MAX_TIME_LEN) {
        ts_len = MAX_TIME_LEN - 1;
    }
    memcpy(out->timestamp, open_br + 1, ts_len);
    out->timestamp[ts_len] = '\0';

    /* 3. Solicitud entre comillas: "METODO /ruta?query HTTP/1.1" */
    const char *q1 = strchr(close_br + 1, '"');
    const char *q2 = q1 ? strchr(q1 + 1, '"') : NULL;
    if (!q1 || !q2 || q2 <= q1 + 1) {
        return -1;
    }

    const char *req_p = q1 + 1;
    while (req_p < q2 && isspace((unsigned char)*req_p)) {
        req_p++;
    }
    size_t m_len = 0;
    while (req_p < q2 && !isspace((unsigned char)*req_p) && m_len + 1 < MAX_METHOD_LEN) {
        out->method[m_len++] = *req_p++;
    }
    out->method[m_len] = '\0';
    if (m_len == 0) {
        return -1;
    }

    while (req_p < q2 && isspace((unsigned char)*req_p)) {
        req_p++;
    }
    const char *url_end = req_p;
    while (url_end < q2 && !isspace((unsigned char)*url_end)) {
        url_end++;
    }
    copiar_url_sin_query(req_p, url_end, out->url, sizeof(out->url));
    if (out->url[0] == '\0') {
        return -1;
    }

    /* 4. Status y bytes tras la segunda comilla (bytes puede ser '-' o numero) */
    const char *after_req = q2 + 1;
    while (*after_req && isspace((unsigned char)*after_req)) {
        after_req++;
    }

    int status = 0;
    int status_chars = 0;
    if (sscanf(after_req, "%d%n", &status, &status_chars) != 1 || status < 100 || status > 599) {
        return -1;
    }
    out->status_code = status;

    const char *bytes_p = after_req + status_chars;
    while (*bytes_p && isspace((unsigned char)*bytes_p)) {
        bytes_p++;
    }

    unsigned long bytes = 0;
    const char *after_bytes = bytes_p;
    if (*bytes_p == '-' && (*(bytes_p + 1) == '\0' || isspace((unsigned char)*(bytes_p + 1)))) {
        bytes = 0;
        after_bytes = bytes_p + 1;
    } else {
        int bytes_chars = 0;
        if (sscanf(bytes_p, "%lu%n", &bytes, &bytes_chars) != 1) {
            return -1;
        }
        after_bytes = bytes_p + bytes_chars;
    }
    out->bytes = bytes;

    /* 5. Tiempo de respuesta opcional al final (en segundos) */
    const char *last_quote = strrchr(after_bytes, '"');
    const char *rt_start = last_quote ? (last_quote + 1) : after_bytes;

    while (*rt_start && (isspace((unsigned char)*rt_start) || *rt_start == '"')) {
        rt_start++;
    }
    if (*rt_start != '\0') {
        char *endptr = NULL;
        double val = strtod(rt_start, &endptr);
        if (endptr != rt_start && val >= 0.0) {
            out->response_time = val;
            out->has_response_time = 1;
        }
    }

    return 0;
}

static void upsert_stat(StatItem *arr, size_t *len, const char *key,
                         double latency, int has_latency) {
    for (size_t i = 0; i < *len; i++) {
        if (strcmp(arr[i].key, key) == 0) {
            arr[i].count++;
            if (has_latency) {
                arr[i].total_latency += latency;
                arr[i].latency_samples++;
            }
            return;
        }
    }
    if (*len < MAX_STAT_ITEMS) {
        size_t idx = (*len)++;
        snprintf(arr[idx].key, sizeof(arr[idx].key), "%s", key);
        arr[idx].count = 1;
        if (has_latency) {
            arr[idx].total_latency = latency;
            arr[idx].latency_samples = 1;
        } else {
            arr[idx].total_latency = 0.0;
            arr[idx].latency_samples = 0;
        }
    }
}

void metrics_init(MetricsAggregator *m) {
    if (!m) return;
    memset(m, 0, sizeof(*m));
}

void metrics_add(MetricsAggregator *m, const LogEntry *entry) {
    if (!m || !entry) return;

    m->total_requests++;
    m->bytes_transferred += entry->bytes;

    if (entry->status_code >= 200 && entry->status_code < 300) {
        m->status_2xx++;
    } else if (entry->status_code >= 300 && entry->status_code < 400) {
        m->status_3xx++;
    } else if (entry->status_code >= 400 && entry->status_code < 500) {
        m->status_4xx++;
    } else if (entry->status_code >= 500 && entry->status_code < 600) {
        m->status_5xx++;
    }

    upsert_stat(m->ips, &m->ip_count, entry->ip, 0.0, 0);
    upsert_stat(m->urls, &m->url_count, entry->url,
                entry->response_time, entry->has_response_time);
}

static int cmp_top_count_desc(const void *a, const void *b) {
    const TopEntry *ea = (const TopEntry *)a;
    const TopEntry *eb = (const TopEntry *)b;
    if (eb->count > ea->count) return 1;
    if (eb->count < ea->count) return -1;
    return strcmp(ea->key, eb->key);
}

static int cmp_top_slow_desc(const void *a, const void *b) {
    const TopEntry *ea = (const TopEntry *)a;
    const TopEntry *eb = (const TopEntry *)b;
    if (eb->avg_latency > ea->avg_latency) return 1;
    if (eb->avg_latency < ea->avg_latency) return -1;
    return strcmp(ea->key, eb->key);
}

void metrics_get_top_ips(const MetricsAggregator *m, TopEntry out[TOP_N], size_t *out_len) {
    size_t n = 0;
    if (!m || !out || !out_len) return;

    TopEntry temp[MAX_STAT_ITEMS];
    for (size_t i = 0; i < m->ip_count; i++) {
        snprintf(temp[i].key, sizeof(temp[i].key), "%s", m->ips[i].key);
        temp[i].count = m->ips[i].count;
        temp[i].avg_latency = 0.0;
    }
    qsort(temp, m->ip_count, sizeof(TopEntry), cmp_top_count_desc);

    n = (m->ip_count < TOP_N) ? m->ip_count : TOP_N;
    for (size_t i = 0; i < n; i++) {
        out[i] = temp[i];
    }
    *out_len = n;
}

void metrics_get_top_urls(const MetricsAggregator *m, TopEntry out[TOP_N], size_t *out_len) {
    size_t n = 0;
    if (!m || !out || !out_len) return;

    TopEntry temp[MAX_STAT_ITEMS];
    for (size_t i = 0; i < m->url_count; i++) {
        snprintf(temp[i].key, sizeof(temp[i].key), "%s", m->urls[i].key);
        temp[i].count = m->urls[i].count;
        temp[i].avg_latency = (m->urls[i].latency_samples > 0)
            ? (m->urls[i].total_latency / (double)m->urls[i].latency_samples)
            : 0.0;
    }
    qsort(temp, m->url_count, sizeof(TopEntry), cmp_top_count_desc);

    n = (m->url_count < TOP_N) ? m->url_count : TOP_N;
    for (size_t i = 0; i < n; i++) {
        out[i] = temp[i];
    }
    *out_len = n;
}

void metrics_get_top_slow_urls(const MetricsAggregator *m, TopEntry out[TOP_N], size_t *out_len) {
    size_t n = 0;
    if (!m || !out || !out_len) return;

    TopEntry temp[MAX_STAT_ITEMS];
    size_t valid_slow = 0;
    for (size_t i = 0; i < m->url_count; i++) {
        if (m->urls[i].latency_samples > 0) {
            snprintf(temp[valid_slow].key, sizeof(temp[valid_slow].key), "%s", m->urls[i].key);
            temp[valid_slow].count = m->urls[i].count;
            temp[valid_slow].avg_latency = m->urls[i].total_latency / (double)m->urls[i].latency_samples;
            valid_slow++;
        }
    }
    qsort(temp, valid_slow, sizeof(TopEntry), cmp_top_slow_desc);

    n = (valid_slow < TOP_N) ? valid_slow : TOP_N;
    for (size_t i = 0; i < n; i++) {
        out[i] = temp[i];
    }
    *out_len = n;
}