#!/usr/bin/env bash
# Запуск Kafka для стенда сравнения без Docker (Linux, нужна Java 17+).
#   bench/kafka_local.sh /путь/к/kafka_2.13-3.8.0.tgz     # распаковать и запустить
#   bench/kafka_local.sh stop                              # остановить
# Дистрибутив: https://archive.apache.org/dist/kafka/3.8.0/kafka_2.13-3.8.0.tgz
# SHA-512: 0A33B7BE7B6FA53249BA80F9D02CDA71ED81927C160AA6EE9BE1E3D3C1C4B504
#          66FFC905293143FD88CEAC7F5E7D8F5BEC28EF972ADDD3C459CC8B1291E738AA
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
DIR=${KAFKA_DIR:-/opt/kafka-dist}
K=$DIR/kafka_2.13-3.8.0
if [[ "${1:-}" == "stop" ]]; then
  "$K/bin/kafka-server-stop.sh" || true
  exit 0
fi
if [[ ! -d "$K" ]]; then
  [[ -f "${1:-}" ]] || { echo "Укажите путь к kafka_2.13-3.8.0.tgz"; exit 1; }
  mkdir -p "$DIR" && tar -xzf "$1" -C "$DIR"
fi
LOGS=$(grep '^log.dirs=' "$HERE/kafka-server.properties" | cut -d= -f2)
rm -rf "$LOGS"
"$K/bin/kafka-storage.sh" format -t "$("$K/bin/kafka-storage.sh" random-uuid)" -c "$HERE/kafka-server.properties"
KAFKA_HEAP_OPTS=${KAFKA_HEAP_OPTS:--Xmx768m -Xms768m} "$K/bin/kafka-server-start.sh" -daemon "$HERE/kafka-server.properties"
for i in $(seq 1 60); do
  if "$K/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --list >/dev/null 2>&1; then
    echo "Kafka запущена: 127.0.0.1:9092"; exit 0
  fi
  sleep 1
done
echo "Kafka не ответила за 60 с, лог: $K/logs/server.log"; exit 1
