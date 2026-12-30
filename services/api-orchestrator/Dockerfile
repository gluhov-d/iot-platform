# syntax=docker/dockerfile:1.7
# Сборка из корня репозитория. Контракты protos и оба HTTP-клиента берутся из Nexus.
#   docker build -f services/api-orchestrator/Dockerfile \
#     --add-host host.docker.internal:host-gateway --build-arg NEXUS_URL=http://host.docker.internal:8091 \
#     -t iot-platform/api-orchestrator:0.1.0 .

# ---------------------------------------------------------------- сборка
FROM eclipse-temurin:25.0.4.1_1-jdk-noble AS build
ARG NEXUS_URL=http://host.docker.internal:8091
WORKDIR /workspace
COPY gradlew settings.gradle.kts build.gradle.kts gradle.properties ./
COPY gradle gradle
# Для конфигурации полного Gradle build нужны build-файлы всех включённых модулей.
COPY protos/build.gradle.kts protos/
COPY avros/build.gradle.kts avros/
COPY services/events-collector-service/build.gradle.kts services/events-collector-service/
COPY services/db-migrator/build.gradle.kts services/db-migrator/
COPY services/device-collector-service/build.gradle.kts services/device-collector-service/
COPY services/device-service-client/build.gradle.kts services/device-service-client/
COPY services/event-service-client/build.gradle.kts services/event-service-client/
COPY services/event-service/build.gradle.kts services/event-service/
COPY services/api-orchestrator/build.gradle.kts services/api-orchestrator/
COPY services/device-service/build.gradle.kts services/device-service/
COPY services/failed-events-processor/build.gradle.kts services/failed-events-processor/
COPY services/api-orchestrator services/api-orchestrator
RUN --mount=type=cache,target=/root/.gradle \
    ./gradlew --no-daemon :services:api-orchestrator:bootJar -x test -PnexusUrl="${NEXUS_URL}" \
 && java -Djarmode=tools -jar services/api-orchestrator/build/libs/api-orchestrator.jar \
      extract --layers --launcher --destination /extracted

# ---------------------------------------------------------------- запуск
FROM eclipse-temurin:25.0.4.1_1-jre-noble
RUN groupadd --system app && useradd --system --gid app app
WORKDIR /app
COPY --from=build /extracted/dependencies/ ./
COPY --from=build /extracted/spring-boot-loader/ ./
COPY --from=build /extracted/snapshot-dependencies/ ./
COPY --from=build /extracted/application/ ./
USER app
EXPOSE 8080
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]
