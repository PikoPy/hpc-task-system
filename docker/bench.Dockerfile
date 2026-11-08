# Стенд сравнительного тестирования: узлы, модуль и клиент бенчмарка в одном
# контейнере; квоты CPU узлов задаются через cgroups (нужен privileged).
FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY proto proto
COPY module module
COPY cmd cmd
RUN CGO_ENABLED=0 go build -o /out/module ./module \
 && CGO_ENABLED=0 go build -o /out/bench ./cmd/bench

FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1 MPLBACKEND=Agg
COPY worker/requirements.txt worker/requirements.txt
COPY bench/requirements.txt bench/requirements.txt
RUN pip install -r bench/requirements.txt
RUN python -c "from sklearn.datasets import fetch_california_housing as f; print(f().data.shape)" \
    || echo "California Housing будет скачан при запуске узлов"
COPY data data
COPY worker/worker.py worker/worker.py
COPY bench/*.py bench/*.sh bench/
COPY --from=build /out/ bin/
ENV BOSTON_CSV=/app/data/BostonHousing.csv
ENTRYPOINT ["bash", "bench/docker_bench.sh"]
