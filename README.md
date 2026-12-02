# LogPulse — Analizador concurrente de logs de servidor web

Proyecto final de Sistemas Operacionales (2026-3) — Universidad Distrital Francisco José de Caldas.

## Compilación y uso
```bash
make clean && make
./logpulse -m lote -t 4 data/access.log
./logpulse -m vivo -t 4 data/access1.log data/access2.log
