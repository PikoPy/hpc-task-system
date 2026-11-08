#!/usr/bin/env bash
# Полное сравнение в Docker: модуль (ECT и Least-Loaded), RabbitMQ, Kafka.
# Параметры через переменные окружения (см. docker-compose.yml, сервис bench).
set -euo pipefail
cd /app
OUT=${OUT:-/app/results/docker}
NODES=${NODES:-1,2,4,8}
CPU=${CPU:-1.0}                      # квота CPU одного узла; 0 — без квот
HETERO=${HETERO:-0.25,0.5,0.75,1.0}  # квоты узлов разной мощности
REPEAT=${REPEAT:-2}                  # набор из 14 задач статьи × REPEAT
LIGHT_N=${LIGHT_N:-400}              # число лёгких задач в сценарии light
RUNS=${RUNS:-3}
SYSTEMS=${SYSTEMS:-module,rabbitmq,kafka}
mkdir -p "$OUT/raw"
B=(python3 bench/run_bench.py --out "$OUT/raw" --runs "$RUNS" --logs "$OUT/logs"
   --amqp "${AMQP_URL:-amqp://guest:guest@rabbitmq:5672/}" --kafka "${KAFKA_SERVERS:-kafka:9092}")

"${B[@]}" --systems "$SYSTEMS" --nodes "$NODES" --cpu "$CPU" --repeat "$REPEAT" --tag _mix
"${B[@]}" --systems module --balancer least-loaded --nodes "$NODES" --cpu "$CPU" --repeat "$REPEAT" --tag _mixll
"${B[@]}" --systems "$SYSTEMS" --hetero "$HETERO" --repeat "$REPEAT" --tag _het
"${B[@]}" --systems module --hetero "$HETERO" --weights 1,1,1,1 --repeat "$REPEAT" --tag _hetw1
"${B[@]}" --systems module --balancer least-loaded --hetero "$HETERO" --repeat "$REPEAT" --tag _hetll
"${B[@]}" --systems "$SYSTEMS" --nodes "$NODES" --cpu "$CPU" --scenario light --n "$LIGHT_N" --tag _light

python3 bench/analyze.py "$OUT/raw" --out "$OUT"
echo "Готово: $OUT/summary.md"
