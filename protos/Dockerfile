# syntax=docker/dockerfile:1.7
# Образ публикации protos: проверяет контракт (buf lint, buf breaking против последнего релиза в Nexus) и кладёт
# версию в Nexus. Запускается одноразовой задачей compose protos-publish; сборка из корня репозитория
# (нужны корневые файлы Gradle):
#   docker build -f protos/Dockerfile -t iot-platform/protos-publish:0.1.0 .

FROM eclipse-temurin:25.0.4.1_1-jdk-noble AS publisher
# curl - для проверки версии в Nexus скриптом публикации
RUN apt-get update && apt-get install -y --no-install-recommends curl \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system app && useradd --system --gid app --create-home app
# buf - из официального образа bufbuild/buf 1.47.2; путь бинарника в образе: /usr/local/bin/buf
COPY --from=bufbuild/buf:1.47.2 /usr/local/bin/buf /usr/local/bin/buf
WORKDIR /workspace
COPY gradlew settings.gradle.kts build.gradle.kts gradle.properties ./
COPY gradle gradle
# settings.gradle.kts подключает все модули: для конфигурации нужны только их build-файлы
COPY avros/build.gradle.kts avros/
COPY services/events-collector-service/build.gradle.kts services/events-collector-service/
COPY services/device-collector-service/build.gradle.kts services/device-collector-service/
COPY services/db-migrator/build.gradle.kts services/db-migrator/
COPY services/device-service-client/build.gradle.kts services/device-service-client/
COPY services/event-service-client/build.gradle.kts services/event-service-client/
COPY services/event-service/build.gradle.kts services/event-service/
COPY services/api-orchestrator/build.gradle.kts services/api-orchestrator/
COPY services/device-service/build.gradle.kts services/device-service/
COPY services/failed-events-processor/build.gradle.kts services/failed-events-processor/
COPY protos protos
# Сборка при создании образа. Кеш /root/.gradle (дистрибутив Gradle, зависимости) после сборки копируется
# для пользователя app - зависимости сборки в образе
RUN --mount=type=cache,target=/root/.gradle \
    ./gradlew --no-daemon :protos:build \
 && mkdir -p /home/app/.gradle && cp -a /root/.gradle/. /home/app/.gradle/ \
 && chown -R app:app /workspace /home/app/.gradle
USER app
ENV GRADLE_USER_HOME=/home/app/.gradle
ENTRYPOINT ["/workspace/protos/scripts/container-publish.sh"]
