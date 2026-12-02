#!/usr/bin/env bash
# scripts/bench_threads.sh - Escalabilidad del pool de parseadores (1, 2, 4, 8 hilos)
#
# Mide, para cada cantidad de hilos y cada repetición:
#   - tiempo real (s)                      -> speedup y eficiencia
#   - pico de memoria residente (VmHWM, kB) -> registro de VmRSS del informe
#
# Uso:
#   scripts/bench_threads.sh -f data/access_1m.log                  # contra ./logpulse
#   scripts/bench_threads.sh -f data/access_1m.log -b tests/build/bench_worker
#   scripts/bench_threads.sh -f data/access_1m.log -r 5 -t "1 2 4 8" -o data/bench_threads.csv
#
# El binario debe aceptar:  BIN -m lote -t N ARCHIVO
set -euo pipefail

BIN="./logpulse"
FILE=""
REPS=5
THREADS="1 2 4 8"
OUT="data/bench_threads.csv"

usage() { sed -n '2,15p' "$0"; exit 2; }

while getopts "b:f:r:t:o:h" opt; do
    case "$opt" in
        b) BIN="$OPTARG" ;;
        f) FILE="$OPTARG" ;;
        r) REPS="$OPTARG" ;;
        t) THREADS="$OPTARG" ;;
        o) OUT="$OPTARG" ;;
        *) usage ;;
    esac
done

[[ -n "$FILE" && -f "$FILE" ]] || { echo "Error: indique un archivo de log existente con -f" >&2; exit 2; }
[[ -x "$BIN" ]]                || { echo "Error: no se puede ejecutar '$BIN' (use -b)" >&2; exit 2; }

mkdir -p "$(dirname "$OUT")"
LINES=$(wc -l < "$FILE")
echo "Binario: $BIN | Archivo: $FILE ($LINES líneas) | Repeticiones: $REPS | CPUs: $(nproc)" >&2
echo "threads,rep,wall_s,vmhwm_kb" > "$OUT"

# Ejecuta una vez y devuelve "wall_s vmhwm_kb".
run_once() {
    local t="$1" start end pid peak=0 kb
    start=$EPOCHREALTIME
    "$BIN" -m lote -t "$t" "$FILE" > /dev/null 2>&1 &
    pid=$!
    # Muestrea el pico de RSS del proceso mientras corre.
    while kill -0 "$pid" 2>/dev/null; do
        kb=$(awk '/^VmHWM:/ {print $2}' "/proc/$pid/status" 2>/dev/null || true)
        [[ -n "${kb:-}" && "$kb" -gt "$peak" ]] && peak=$kb
        sleep 0.02
    done
    wait "$pid" || { echo "Error: $BIN terminó con fallo (t=$t)" >&2; exit 1; }
    end=$EPOCHREALTIME
    awk -v s="$start" -v e="$end" -v p="$peak" 'BEGIN { printf "%.3f %d\n", e - s, p }'
}

# Calentamiento (carga el archivo en la caché de página; no se registra).
"$BIN" -m lote -t 1 "$FILE" > /dev/null 2>&1 || true

for t in $THREADS; do
    for r in $(seq 1 "$REPS"); do
        read -r wall hwm < <(run_once "$t")
        echo "$t,$r,$wall,$hwm" >> "$OUT"
        printf '  hilos=%-2s rep=%s  %8ss  VmHWM=%s kB\n' "$t" "$r" "$wall" "$hwm" >&2
    done
done

# Resumen: mediana por cantidad de hilos, speedup y eficiencia respecto a 1 hilo.
echo >&2
echo "Resumen (mediana de $REPS repeticiones):" >&2
awk -F, 'NR > 1 {
            k = $1; n[k]++; w[k, n[k]] = $3; m[k] = ($4 > m[k]) ? $4 : m[k]
         }
         function median(k,   i, j, tmp, a, c) {
            c = n[k]
            for (i = 1; i <= c; i++) a[i] = w[k, i]
            for (i = 1; i <= c; i++) for (j = i + 1; j <= c; j++)
                if (a[j] < a[i]) { tmp = a[i]; a[i] = a[j]; a[j] = tmp }
            return (c % 2) ? a[(c + 1) / 2] : (a[c / 2] + a[c / 2 + 1]) / 2
         }
         END {
            printf "%-8s %-10s %-9s %-11s %s\n", "hilos", "mediana_s", "speedup", "eficiencia", "VmHWM_max_kB"
            base = 0
            nk = 0
            for (k in n) keys[++nk] = k + 0
            for (i = 1; i <= nk; i++) for (j = i + 1; j <= nk; j++)
                if (keys[j] < keys[i]) { tmp = keys[i]; keys[i] = keys[j]; keys[j] = tmp }
            for (i = 1; i <= nk; i++) {
                k = keys[i]; md = median(k)
                if (i == 1) base = md
                printf "%-8d %-10.3f %-9.2f %-11.2f %d\n", k, md, base / md, (base / md) / (k / keys[1]), m[k]
            }
         }' "$OUT" >&2
echo "CSV guardado en: $OUT" >&2
