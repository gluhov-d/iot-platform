# syntax=docker/dockerfile:1.7
# Сборка из корня репозитория (контекст — корень, как у остальных сервисов; правила исключений — в корневом .dockerignore):
#   docker build -f services/router-manager/Dockerfile \
#     --add-host host.docker.internal:host-gateway --build-arg NEXUS_URL=http://host.docker.internal:8091 \
#     --build-arg PROTOS_VERSION=1.0.0 -t iot-platform/router-manager:0.1.0 .
# Контракт gRPC берётся из Nexus явной версией PROTOS_VERSION и генерируется здесь (ADR-0024); в образ попадает только бинарник.

# ---------------------------------------------------------------- сборка
FROM golang:1.26.11-bookworm AS build
# Адрес Nexus и версия protos — без значений по умолчанию: задаются при сборке (в compose — из .env).
ARG NEXUS_URL
ARG PROTOS_VERSION
ENV CGO_ENABLED=0 GOFLAGS=-buildvcs=false
# buf — из образа bufbuild/buf той же версии, что в scripts/generate.sh (R13, R21).
COPY --from=bufbuild/buf:1.47.2 /usr/local/bin/buf /usr/local/bin/buf
WORKDIR /src/services/router-manager

# Плагины генерации — версии R13; generate.sh проверяет их по --version и не переустанавливает.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.6 \
 && go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1

# Слой зависимостей: меняется только при смене go.mod / go.sum.
COPY services/router-manager/go.mod services/router-manager/go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY services/router-manager/ ./
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    NEXUS_URL="${NEXUS_URL}" PROTOS_VERSION="${PROTOS_VERSION}" sh scripts/generate.sh \
 && go build -trimpath -ldflags="-s -w" -o /out/router-manager ./cmd/router-manager

# ---------------------------------------------------------------- запуск
FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=build /out/router-manager /app/router-manager
USER nonroot
# Порты — значения по умолчанию из .env.example (ROUTER_MANAGER_GRPC_PORT, ROUTER_MANAGER_METRICS_PORT);
# настоящие порты задаёт окружение контейнера.
EXPOSE 9090 8081
# Проверка здоровья без shell: подкоманда healthcheck (gRPC health на ROUTER_MANAGER_GRPC_PORT). --timeout — её срок.
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 CMD ["/app/router-manager", "healthcheck"]
ENTRYPOINT ["/app/router-manager"]
CMD ["serve"]
