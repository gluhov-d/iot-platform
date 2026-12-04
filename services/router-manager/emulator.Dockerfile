# Образ эмулятора роутеров (FR-020): программа cmd/router-emulator, пакет emulator.
# Сборка из корня репозитория (контекст — корень, как у сервиса):
#   docker build -f services/router-manager/emulator.Dockerfile \
#     --build-arg NEXUS_URL=<адрес Nexus> --build-arg PROTOS_VERSION=<версия protos> \
#     -t iot-rm-emulator:<тег> .
# Контракт protos генерируется при сборке из артефакта Nexus (scripts/generate.sh), buf — из образа bufbuild/buf.

FROM golang:1.26.11-bookworm AS build
ARG NEXUS_URL
ARG PROTOS_VERSION
COPY --from=bufbuild/buf:1.47.2 /usr/local/bin/buf /usr/local/bin/buf
ENV GOFLAGS=-buildvcs=false CGO_ENABLED=0
WORKDIR /src/services/router-manager

COPY services/router-manager/go.mod services/router-manager/go.sum ./
RUN go mod download

COPY services/router-manager/ ./
RUN sh scripts/generate.sh
RUN go build -trimpath -ldflags="-s -w" -o /out/router-emulator ./cmd/router-emulator

# Без оболочки и healthcheck: эмулятор не обслуживает запросов, состояние видно по /metrics на EMULATOR_METRICS_PORT.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/router-emulator /app/router-emulator
USER nonroot
ENTRYPOINT ["/app/router-emulator"]
