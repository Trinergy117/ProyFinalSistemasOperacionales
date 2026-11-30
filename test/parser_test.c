#include "metrics.h"
#include <assert.h>
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void run_edge_case_tests(void) {
    LogEntry entry;

    /* 1. Bytes en '-' (0 bytes) y query string recortada en '?' */
    const char *dash_bytes_line =
        "192.168.1.10 - - [09/Nov/2026:14:03:51 -0500] \"GET /api/notas?id=42&sec=so HTTP/1.1\" 302 - \"Mozilla/5.0\" 0.125";
    assert(parse_log_line(dash_bytes_line, &entry) == 0);
    assert(strcmp(entry.ip, "192.168.1.10") == 0);
    assert(strcmp(entry.method, "GET") == 0);
    assert(strcmp(entry.url, "/api/notas") == 0);
    assert(entry.status_code == 302);
    assert(entry.bytes == 0UL);
    assert(entry.has_response_time == 1);
    assert(fabs(entry.response_time - 0.125) < 1e-6);

    /* 2. Sin tiempo de respuesta al final (has_response_time == 0) */
    const char *no_latency_line =
        "10.0.0.15 - - [09/Nov/2026:14:04:00 -0500] \"POST /login HTTP/1.1\" 200 512 \"curl/8.0\"";
    assert(parse_log_line(no_latency_line, &entry) == 0);
    assert(strcmp(entry.url, "/login") == 0);
    assert(entry.status_code == 200);
    assert(entry.bytes == 512UL);
    assert(entry.has_response_time == 0);

    /* 3. Lineas corruptas, vacias y puntero nulo */
    assert(parse_log_line("", &entry) == -1);
    assert(parse_log_line("   \n", &entry) == -1);
    assert(parse_log_line("192.168.1.10 - - [sin cierre \"GET /a HTTP/1.1\" 200 10", &entry) == -1);
    assert(parse_log_line("192.168.1.10 - - [09/Nov/2026:14:04:00 -0500] \"GET /a HTTP/1.1\" 999 10", &entry) == -1);
    assert(parse_log_line(NULL, &entry) == -1);
    assert(parse_log_line(no_latency_line, NULL) == -1);

    /* 4. Verificar que la linea sin latencia no entra al Top de URLs lentas */
    MetricsAggregator agg;
    metrics_init(&agg);
    assert(parse_log_line(no_latency_line, &entry) == 0);
    metrics_add(&agg, &entry);

    TopEntry slow[TOP_N];
    size_t slow_len = 99;
    metrics_get_top_slow_urls(&agg, slow, &slow_len);
    assert(slow_len == 0);

    printf("Pruebas de casos borde: OK\n");
}

static void print_top(const char *title, const TopEntry *list, size_t len, int show_avg) {
    printf("\n=== %s ===\n", title);
    for (size_t i = 0; i < len; i++) {
        if (show_avg) {
            printf("%zu. %-35s | reqs: %lu | prom: %.4f s\n",
                   i + 1, list[i].key, list[i].count, list[i].avg_latency);
        } else {
            printf("%zu. %-35s | reqs: %lu\n",
                   i + 1, list[i].key, list[i].count);
        }
    }
}

int main(int argc, char *argv[]) {
    run_edge_case_tests();

    const char *path = (argc >= 2) ? argv[1] : "data/access_1m.log";
    FILE *fp = fopen(path, "r");
    if (!fp) {
        perror("Error abriendo log");
        return 1;
    }

    MetricsAggregator agg;
    metrics_init(&agg);

    char line[4096];
    while (fgets(line, sizeof(line), fp) != NULL) {
        LogEntry entry;
        if (parse_log_line(line, &entry) == 0) {
            metrics_add(&agg, &entry);
        } else {
            agg.malformed_lines++;
        }
    }
    fclose(fp);

    printf("Total validas   : %lu\n", agg.total_requests);
    printf("Mal formadas    : %lu\n", agg.malformed_lines);
    printf("Bytes totales   : %lu\n", agg.bytes_transferred);
    printf("2xx:%lu 3xx:%lu 4xx:%lu 5xx:%lu\n",
           agg.status_2xx, agg.status_3xx, agg.status_4xx, agg.status_5xx);

    TopEntry top[TOP_N];
    size_t len = 0;

    metrics_get_top_ips(&agg, top, &len);
    print_top("Top IPs", top, len, 0);

    metrics_get_top_urls(&agg, top, &len);
    print_top("Top URLs (sin query)", top, len, 0);

    metrics_get_top_slow_urls(&agg, top, &len);
    print_top("Top URLs mas lentas", top, len, 1);

    return 0;
}