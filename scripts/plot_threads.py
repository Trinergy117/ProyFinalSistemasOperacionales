#!/usr/bin/env python3
"""scripts/plot_threads.py - Gráfica de escalabilidad para el informe técnico.

Lee el CSV de bench_threads.sh y genera data/escalabilidad_hilos.png con:
  (izq.) tiempo (mediana, con min-max) vs. hilos
  (der.) speedup medido vs. ideal

Uso: python3 scripts/plot_threads.py [data/bench_threads.csv] [salida.png]
Requiere: matplotlib  (pip install matplotlib)
"""
import csv
import statistics
import sys
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

src = sys.argv[1] if len(sys.argv) > 1 else "data/bench_threads.csv"
dst = sys.argv[2] if len(sys.argv) > 2 else "data/escalabilidad_hilos.png"

walls = defaultdict(list)
with open(src, newline="") as fh:
    for row in csv.DictReader(fh):
        walls[int(row["threads"])].append(float(row["wall_s"]))

threads = sorted(walls)
med = [statistics.median(walls[t]) for t in threads]
lo = [min(walls[t]) for t in threads]
hi = [max(walls[t]) for t in threads]
speedup = [med[0] / m for m in med]
ideal = [t / threads[0] for t in threads]

fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 4))

a1.errorbar(threads, med, yerr=[[m - l for m, l in zip(med, lo)],
                                [h - m for m, h in zip(med, hi)]],
            marker="o", capsize=4)
a1.set_xlabel("Hilos parseadores (-t)")
a1.set_ylabel("Tiempo de ejecución (s)")
a1.set_title("Tiempo vs. número de hilos")
a1.set_xticks(threads)
a1.grid(alpha=0.3)

a2.plot(threads, speedup, marker="o", label="Medido")
a2.plot(threads, ideal, linestyle="--", label="Ideal (lineal)")
a2.set_xlabel("Hilos parseadores (-t)")
a2.set_ylabel("Speedup respecto a 1 hilo")
a2.set_title("Speedup")
a2.set_xticks(threads)
a2.legend()
a2.grid(alpha=0.3)

fig.tight_layout()
fig.savefig(dst, dpi=150)
print("Gráfica guardada en", dst)
