#include "metrics.h"
#include <stdio.h>
#include <stdlib.h>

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