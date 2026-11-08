# Модуль-диспетчер + утилиты client и loadtest.
FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY proto proto
COPY module module
COPY cmd cmd
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/module ./module \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/loadtest ./cmd/loadtest \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/client ./cmd/client

FROM alpine:3.20
COPY --from=build /out/ /usr/local/bin/
COPY config.json /etc/hpc/config.json
EXPOSE 8080
ENTRYPOINT ["module", "-config", "/etc/hpc/config.json"]
