# Tasks: router-manager — команды роутерам

**Input**: [spec.md](spec.md), [plan.md](plan.md), [data-model.md](data-model.md), [research.md](research.md),
[router_manager.proto](contracts/router_manager.proto), [quickstart.md](quickstart.md), правила агента — [AGENTS.md](../../AGENTS.md).

Формат: `- [ ] TNNN [P?] [Mac?] действие — файлы (требования)`. `[P]` — можно параллельно: другие файлы, нет зависимости от
незавершённых задач. Тест пишется раньше кода, который он проверяет, и сначала падает. **ЧЕЛОВЕК** — шаг выполняет человек:
исполнитель останавливается и ждёт. `(Rn)` — задача проверяет предположение research.md: не подтвердилось — остановиться и
сообщить. Решения со статусом «Проверено» (R1–R6, R8–R14, R16–R18) записаны в задачах как требования; R7, R15 и R24 (частично), R19–R23, R25–R27
проверяют задачи с пометкой `(Rn)`.

**Место выполнения.** Go-сборка и тесты — в контейнере `golang:1.26.11-bookworm` (`docker run`, тома `iot-rm-gomod`,
`iot-rm-gobuild`) на стенде владельца (macOS, arm64): на VPS не хватает диска под модули и кэш сборки Go. `docker build` и
`make up` по ssh на Mac не работают (keychain) — образы собирает человек в своём терминале; задачи с этим помечены `[Mac]`.
Gradle-задачи (`protos`, `db-migrator`) — где обычно.

**Пакеты для исполнителей.** Файлы пакетов не пересекаются; `docker-compose.yaml`, `.env.example`, `Makefile` в каждый момент
правит один владелец, по порядку P1 → P2 → P3 → P7. Пакеты P4, P5, P6 их не трогают: новые переменные называют в отчёте (имена
уже в plan.md). Порядок: P1 → P2 ‖ P3 → P4 ‖ P5 → P6 → P7 → P8 (необязательно) → P10 (ревью реализации) → P9 (converge). Отчёт исполнителя: изменённые файлы,
отмеченные `[X]`, RED → GREEN, число тестов из `go test -json` (`"Action":"pass"` по тестам) или `build/test-results`, вывод
команд Checkpoint, «не проверено».

Сокращения путей:

| Сокращение | Путь |
|---|---|
| `PR` | `protos` |
| `RM` | `services/router-manager` |
| `DBM` | `services/db-migrator` |
| `INF` | `infrastructure` |

## Phase 1 (P1): Контракт protos

- [X] T001 Проект `protos` по образцу avros: `include("protos")` в `settings.gradle.kts`; `PR/build.gradle.kts` (группа
  `com.github.gluhov.iotplatform`, версия `1.0.0`, jar `protos` с `proto/**` и `buf.yaml`, публикация `maven-releases`/`maven-snapshots`
  как в `avros/build.gradle.kts`); `PR/proto/iotplatform/router/v1/router_manager.proto` — дословно
  [contracts/router_manager.proto](contracts/router_manager.proto); `PR/buf.yaml` (lint STANDARD без исключений, breaking WIRE_JSON);
  строка `COPY protos/build.gradle.kts protos/` в Dockerfile всех подпроектов Gradle (AGENTS.md) — `settings.gradle.kts`, `PR/*`,
  `avros/Dockerfile`, `services/*/Dockerfile` (FR-001)
- [X] T002 Тест совместимости до кода: `PR/scripts/compat-test.sh` — копии контракта с удалённым полем без `reserved` и с
  переименованным значением enum (`PR/src/test/compat/`) дают код ≠ 0, с новым полем — 0; падает, пока нет T003 (FR-001)
- [X] T003 Задача Gradle `checkProtosCompatibility`: последний релиз из Nexus (`maven-metadata.xml`, как `checkAvrosCompatibility`),
  распаковка в `build/protos-previous`, `buf lint`, `buf breaking --against build/protos-previous` (правила из `buf.yaml`); нет
  релиза — первая публикация; публикация зависит от проверки; `PR/scripts/check.sh` — `PR/build.gradle.kts`, `PR/scripts/check.sh` (FR-001)
- [X] T004 [Mac] `PR/Dockerfile` (`eclipse-temurin:25.0.4.1_1-jdk-noble` + `COPY --from=bufbuild/buf:1.47.2 /usr/bin/buf`; путь сверить
  в образе) и `PR/scripts/container-publish.sh` (версия есть и jar совпадает — пропуск; отличается — ошибка); сервис Compose
  `protos-publish` (после `nexus-init`), цели `protos-check` (проверка в контейнере, без публикации), `protos-up`; `PROTOS_VERSION`,
  `PROTOS_IMAGE_TAG` в `.env.example` — `PR/Dockerfile`, `PR/scripts/container-publish.sh`, `INF/docker-compose.yaml`, `Makefile`,
  `.env.example` (FR-001)
- [X] T005 **ЧЕЛОВЕК** (необратимо: версия в Nexus не перезаписывается) Опубликовать protos 1.0.0: `make protos-up`; проверить
  `curl -sf -o /dev/null -w '%{http_code}' $NEXUS/repository/maven-releases/com/github/gluhov/iotplatform/protos/1.0.0/protos-1.0.0.jar` = 200 (FR-001)

**Checkpoint**: `make protos-check` проходит; `PR/scripts/compat-test.sh` — код 0 (все сценарии как ожидалось); после T005 jar в Nexus.

## Phase 2 (P2): База, миграции, Keycloak

- [X] T006 (R22) `INF/init/postgres/router-manager-db-init.sh` (`/bin/sh`, `chmod +x`, `git add --chmod=+x`): база
  `${ROUTER_MANAGER_DB_NAME}` при отсутствии, роль `${ROUTER_MANAGER_DB_USER}` (`LOGIN`) при отсутствии, `ALTER ROLE … PASSWORD`
  из окружения на каждом запуске, `CONNECT` на базу; сначала проверка на одноразовом PostgreSQL: два запуска подряд — код 0,
  роль одна, новый пароль действует (FR-015)
- [X] T007 db-migrator, тест до кода: `DBM/src/test/java/…/dbmigrator/MigrationTargetTest.java` — `MIGRATION_SET=router-manager`
  даёт одну цель из `DB_URL`, `DB_USER`, `DB_PASSWORD` и каталог `db/migration/router-manager`; без переменной — прежние шарды и `devices`; затем
  `DBM/src/main/java/…/dbmigrator/{DbMigrator.java,MigrationTarget.java}` (FR-015)
- [X] T008 [P] Миграция `DBM/src/main/resources/db/migration/router-manager/V1__router_commands.sql` — DDL дословно из
  [data-model.md](data-model.md): `router_commands`, `router_command_events`, `router_auth_replay`, права (FR-010, FR-015, FR-018)
- [X] T009 Compose: у `postgres` убрать `profiles: [platform]`; сервисы `router-manager-db-init` (образ `postgres:${POSTGRES_VERSION}`,
  после `postgres` healthy) и `db-migrator-router-manager` (образ db-migrator, `MIGRATION_SET=router-manager`, `DB_URL`/`DB_USER`/`DB_PASSWORD` по plan.md, после db-init);
  переменные `ROUTER_MANAGER_DB_*` в `.env.example` — `INF/docker-compose.yaml`, `.env.example` (FR-015, FR-021)
- [X] T010 Realm: клиент `router-manager` (роли `commands.read`, `commands.write`), `router-manager-consumer` (сервисная учётка,
  обе роли, mapper аудитории), `router-manager-reader` (`commands.read`), секреты `${ROUTER_MANAGER_CONSUMER_SECRET}`,
  `${ROUTER_MANAGER_READER_SECRET}` — как у `device-service-*`; переменные у `keycloak` в Compose и в `.env.example` —
  `INF/config/keycloak/iot-platform-realm.json`, `INF/docker-compose.yaml`, `.env.example` (FR-017)

**Checkpoint**: `./gradlew :services:db-migrator:test` зелёный; `make check`; [Mac] `make up` с пустыми томами — таблица
`router_commands` и индексы есть, у `router_manager` нет `DELETE`; токен `router-manager-consumer` с `aud` `router-manager`.

## Phase 3 (P3): Каркас Go и домен

- [X] T011 (R20) Go-модуль: `RM/go.mod` (модуль `github.com/gluhov-d/iot-platform/services/router-manager`, версии из plan.md),
  `RM/buf.gen.yaml` (локальные плагины, R13), `RM/scripts/generate.sh` (скачать `protos-${PROTOS_VERSION}.jar` из Nexus
  `maven-public`, распаковать, `buf generate` в `internal/gen`), `RM/.gitignore` (`internal/gen/`), цели `rm-generate`, `rm-test`
  (`go test -race ./...`), `rm-coverage` (≥ 70 %, `RM/scripts/coverage.sh`), `rm-it` (с `/var/run/docker.sock`, тег
  `integration`) — в `Makefile` (контейнер `golang:1.26.11-bookworm`); проверка R20: `go build ./... && go vet ./...` с одним
  сгенерированным пакетом для двух программ (FR-002, FR-025)
- [X] T012 [P] Тест до кода `RM/internal/domain/model/command_test.go` — переходы статусов (все пары таблицы data-model.md) и
  проверка полей; затем `RM/internal/domain/model/{command.go,errors.go}` (FR-004, FR-007, FR-008)
- [X] T013 [P] Тест до кода `RM/internal/config/config_test.go` — разбор окружения, отказ при `ROUTER_NEG_CACHE_TTL +
  ROUTER_REQUEST_TIMEOUT ≥ 20s` и пустых секретах; затем `RM/internal/config/config.go` (FR-012, FR-014, FR-016)
- [X] T014 [P] Тест до кода `RM/internal/adapter/in/grpc/auth/jwt_test.go` (JWKS на `httptest`, свои ключи): сценарии R15 —
  `UNAUTHENTICATED` и `PERMISSION_DENIED`, строгий старт без JWKS; затем `RM/internal/adapter/in/grpc/auth/jwt.go`
  (keyfunc/v3, `iss` из `KEYCLOAK_ISSUER_URI`, ключи по `KEYCLOAK_JWK_SET_URI`, R16) (FR-017, FR-019)
- [X] T015 [P] (R23) Тест до кода `RM/internal/routerauth/routerauth_test.go` — таблица R17 на строке подписи data-model.md, подмена
  каждого поля тела и nonce, бенчмарк; `RM/internal/adapter/in/grpc/auth/router_test.go` на заглушках двух хранилищ
  одноразовости (Redis, PostgreSQL) и часов: повтор → `UNAUTHENTICATED`; ошибка Redis → проверка в PostgreSQL и режим PostgreSQL
  на `ROUTER_AUTH_REPLAY_TTL`, в нём повтор, известный любому хранилищу, отвергается; ошибка обоих → `UNAVAILABLE`; неверная
  подпись ни в одно хранилище не пишется; затем `RM/internal/routerauth/{sign.go,verify.go}`, перехватчик
  `RM/internal/adapter/in/grpc/auth/{router.go,replay_guard.go}` и `SET NX` в `RM/internal/adapter/out/redis/replay.go` (FR-018)
- [X] T016 Тест до кода `RM/internal/domain/service/command_service_test.go` на заглушках портов: опрос с записью «нет команды» —
  без вызова хранилища; промах — выдача, при пустом ответе — запись с поколением до запроса; создание — хранилище, затем
  поколение; повтор создания — ответ из записи хранилища с её статусом и `created = false`; ошибка записи — `COMMAND_NOT_CREATED`
  или `RESULT_UNKNOWN` по классу ошибки порта; ошибка кэша — путь через хранилище; ответ роутера по таблице data-model.md,
  поздний ответ — счётчик; затем
  `RM/internal/domain/port/*.go`, `RM/internal/domain/service/command_service.go` (FR-004…FR-008, FR-012, FR-013)
- [X] T017 Тест до кода `RM/internal/domain/service/stuck_scanner_test.go` — проход вызывает одну операцию хранилища «перевести и
  записать события», `+1` к счётчику на команду, ошибка хранилища пропускает такт; `RM/internal/domain/service/event_publisher_test.go` —
  строка `command_stuck` на каждое событие пачки и только затем подтверждение, ошибка логгера или подтверждения — события не
  подтверждены и уходят в следующем такте; затем `RM/internal/domain/service/{stuck_scanner.go,event_publisher.go}` (FR-010)
- [X] T018 [P] Тест границ пакетов `RM/internal/archtest/arch_test.go`: `internal/domain/...` не импортирует `internal/adapter/...`,
  `internal/observability`, `internal/gen`, pgx, go-redis, grpc (`go list -deps`) (FR-025)

**Checkpoint**: `make rm-test` — все тесты зелёные с `-race`; `make rm-coverage` по пакетам домена и проверки ≥ 70 %.

## Phase 4 (P4): Адаптеры и сервер

- [X] T019 Тест до кода `RM/internal/adapter/out/postgres/repository_it_test.go` (тег `integration`, `postgres:16-alpine`, схема —
  SQL из T008): два пула × 16 горутин выдают 500 команд ровно по разу (R1); проход зависших из двух пулов — каждую один раз (R2);
  повторный ответ — 0 строк (R3); создание с тем же `request_id` — одна строка, второй вызов `created = false` с текущим статусом;
  (R25) у каждой переведённой команды ровно одно событие, публикация из двух пулов — каждое событие подтверждено один раз,
  публикация с откатом транзакции после записи лога — событие снова в выборке; резервная одноразовость `router_auth_replay` —
  второй `INSERT` той же подписи из другого пула даёт «повтор», истёкшая запись принимается заново, очистка удаляет истёкшие; затем
  `RM/internal/adapter/out/postgres/{repository.go,events.go,replay.go}` (pgx, `otelpgx`, выражения data-model.md) (FR-004…FR-010, FR-015, FR-018)
- [X] T020 (R24) Тест `RM/internal/adapter/out/postgres/deadline_it_test.go`: запрос с дедлайном 200 мс прерывается, ошибка
  `DEADLINE_EXCEEDED`-класса, пул исправен (R4); классификация ошибки создания: PostgreSQL остановлен до соединения —
  «не создана» (`SafeToRetry`), отказ выражения сервером — «не создана», срок истёк после отправки `INSERT` (блокировка строки
  в соседней транзакции) — «неизвестно»; затем классификатор в `RM/internal/adapter/out/postgres/errors.go` (FR-004, FR-014)
- [X] T021 (R7, R23) Сначала `RM/internal/adapter/out/redis/cache_it_test.go`: на приостановленном Redis вызов с контекстом 300 мс
  возвращается не позже 400 мс при `ContextTimeoutEnabled: true` (и не возвращается без флага); затем гонка поколения (R5),
  пауза и восстановление (R6), Sentinel по именам (R8), `SET NX` подписи при паузе — ошибка за срок вызова; затем
  `RM/internal/adapter/out/redis/cache.go` (FailoverClient, Lua из data-model.md, `redisotel`) (FR-012…FR-014, FR-018)
- [X] T022 [P] Тест до кода `RM/internal/observability/observability_test.go`: строка slog JSON с `traceId`/`spanId` из контекста;
  реестр метрик содержит все имена FR-022 и ни одной метки `router_id`/`command_id`; затем `RM/internal/observability/{log.go,
  trace.go,metrics.go}` (OTLP gRPC в `OTEL_EXPORTER_OTLP_ENDPOINT`) (FR-022, FR-023)
- [X] T023 Тест до кода `RM/internal/adapter/in/grpc/server_test.go` (bufconn): коды таблицы «Ошибки» plan.md для каждого метода,
  `ErrorInfo` `COMMAND_NOT_CREATED` / `RESULT_UNKNOWN` у `CreateCommand`, поле `created`, `more_pending`, перехват паники → `INTERNAL`, срок = меньшее из клиента и `ROUTER_REQUEST_TIMEOUT`, health; затем
  `RM/internal/adapter/in/grpc/{admin.go,agent.go,interceptors.go,server.go}` (FR-003…FR-007, FR-014, FR-019)
- [X] T024 Тест до кода `RM/cmd/router-manager/main_test.go` на коды `healthcheck` (R10, 0/1); затем `RM/cmd/router-manager/main.go`:
  подкоманды `serve` и `healthcheck`, сборка зависимостей, строгий старт JWKS, проход зависших и снимок статусов по таймерам,
  reflection по `ROUTER_GRPC_REFLECTION`, SIGTERM → `NOT_SERVING` → `GracefulStop` (FR-003, FR-010, FR-016)
- [X] T025 (R21) [Mac] `RM/Dockerfile`: этап сборки — `golang:1.26.11-bookworm`, `buf` из `bufbuild/buf:1.47.2`, плагины `go install`
  версий R13, `scripts/generate.sh` с `ARG NEXUS_URL`, `ARG PROTOS_VERSION`; итог — `gcr.io/distroless/static-debian12:nonroot`,
  `USER nonroot`, `HEALTHCHECK ["/app/router-manager","healthcheck"]`; `RM/.dockerignore`; проверка — человек собирает образ
  (`docker compose … build router-manager`) с пустым `internal/gen` (FR-002, FR-021)

**Checkpoint**: `make rm-test`, `make rm-it` по пакетам адаптеров зелёные; [Mac] образ router-manager собран.

## Phase 5 (P5): Эмулятор роутеров

- [X] T026 Тест до кода `RM/emulator/emulator_test.go` на заглушке `RouterAgentService` (bufconn): доли отказов и молчания на 1000
  командах в пределах ±5 %, опрос сразу при `more_pending`, молчащий роутер не вызывает `ReportResult`, подпись R17; затем
  `RM/emulator/{fleet.go,router.go,metrics.go}`, `RM/cmd/router-emulator/main.go` (параметры FR-020, клиент `dns:///…` с
  `round_robin`, R11; подкоманда `sign <router-id> <метод> [command_id outcome message]` печатает метаданные подписи (с новым nonce) для `grpcurl -H`),
  `RM/emulator.Dockerfile` (два этапа) (FR-020)

**Checkpoint**: `make rm-test` зелёный, в том числе `./emulator/...`.

## Phase 6 (P6): Интеграционные тесты

- [X] T027 Каркас `RM/it/harness_test.go` (тег `integration`): testcontainers-go 0.45.0 (R12) — `postgres:16-alpine` со схемой из T008
  и ролью `router_manager`, `redis:8.6.7-alpine`, `quay.io/keycloak/keycloak:26.0.8` с realm из `INF/config/keycloak` (файл —
  с правами 0644); один или два сервера router-manager в процессе на своих портах; эмулятор — пакет `emulator`; приём строк лога
  (обработчик slog в памяти); счётчик SQL (`pgx` QueryTracer) (FR-026)
- [X] T028 `RM/it/full_path_test.go`: `TestCommandReachesSuccess`, `TestRouterFailureMarksFailed`, `TestCreateRetryAfterCompletion`
  (повтор с тем же `request_id` после SUCCESS — `SUCCESS`, `created = false`), `TestCreateRetryAfterUnknownResult` (ответ задержан
  после фиксации обёрткой хранилища, клиент получает `RESULT_UNKNOWN`, повтор возвращает ту же команду, строка одна) (R24)
  (FR-004, FR-005, FR-007, FR-026)
- [X] T029 (R25) `RM/it/stuck_test.go`: `TestStuckCommandFailsWithAlertEvent` — доля молчащих 1.0, срок 2 с, два экземпляра: FAILED
  (`TIMEOUT`), у каждой команды событие в `router_command_events`, хотя бы одна строка `command_stuck` с её `command_id`, после
  прогона неотправленных нет; `TestStuckEventSurvivesInstanceStop` — публикация первого экземпляра останавливается после
  перевода (тестовая точка остановки до записи лога и вариант после записи до подтверждения), экземпляр закрыт, второй отправляет
  событие; поздний ответ — `applied = false` (FR-010, FR-011, SC-004)
- [X] T030 `RM/it/two_instances_test.go`: `TestTwoInstancesIssueOnce` — 50 роутеров, 1000 команд, два экземпляра: каждая получена
  один раз, 1000 итоговых статусов; остановка одного экземпляра посреди прогона — остальные команды доходят (FR-009, FR-016, SC-003)
- [X] T031 `RM/it/negative_cache_test.go`: `TestRepeatedEmptyPollSkipsDatabase` — второй опрос без команды: 0 SQL;
  `TestCommandIssuedByThirdPoll` — уменьшенные сроки с тем же неравенством, что в продуктиве (`срок записи + срок вызова < 2 × интервал`: 0,7 + 0,2 < 2 × 1 с), Redis приостановлен на время создания:
  команда получена не позже третьего опроса (FR-012, SC-001, SC-002)
- [X] T032 `RM/it/redis_down_test.go`: `TestWorksWithRedisPaused` — создание, выдача, ответ при `docker pause` Redis; после
  `unpause` опрос снова из кэша (FR-013)
- [X] T033 `RM/it/auth_test.go`: `TestAdminWithoutToken`, `TestAdminForeignAudience` (токен `device-service-consumer`),
  `TestReaderCannotCreate`, `TestUserTokenDenied` (пользовательский токен → `PERMISSION_DENIED`), `TestConsumerCreatesAndReads`,
  `TestRouterWrongKeyRejected`, `TestUnsignedRouterRequest` (без метаданных подписи → `UNAUTHENTICATED`), `TestReplayedRequestRejected`
  (тот же запрос дважды → второй `UNAUTHENTICATED`), `TestTamperedReportRejected` (изменённый `outcome`), `TestReplayRejectedWithRedisPaused`
  (Redis приостановлен: повтор принятого запроса на тот же и на второй экземпляр — `UNAUTHENTICATED` через PostgreSQL; после
  `unpause` повтор той же подписи — тоже отказ) (R15, R23) (FR-017, FR-018, SC-005)
- [X] T034 `RM/it/deadline_trace_test.go`: `TestDeadlineReachesStorage` (FR-014), `TestPollTraceHasRedisAndPostgresSpans` —
  экспортёр в памяти: родитель спанов Redis и pgx — спан сервера, `traceId` строки лога совпадает (FR-023)

**Checkpoint**: `make rm-it` — все тесты T019–T034 зелёные; `make rm-test`; `make rm-coverage` ≥ 70 %.

## Phase 7 (P7): Стенд, наблюдаемость, документация

- [X] T035 Compose: `router-manager` (`deploy.replicas: 2`, `ROUTER_MANAGER_PORTS`, сборка с `NEXUS_URL`/`PROTOS_VERSION` и
  `extra_hosts` как у device-service, `depends_on` на `db-migrator-router-manager`, `protos-publish`, Redis + Sentinel, `keycloak`,
  healthcheck exec `healthcheck`, `restart` из `*default-restart` — перезапуск после остановки, ADR-0025), `router-emulator` (профиль `emulator`); все переменные plan.md в `.env.example`; цель
  `rm-emulator-up` — `INF/docker-compose.yaml`, `.env.example`, `Makefile` (FR-021)
- [X] T036 Alloy: `discovery.dns` + `prometheus.scrape` с `job_name = "router-manager"` и `"router-emulator"`, `metrics_path = "/metrics"`;
  `loki.process` для `router-manager` — метка `level`, `trace_id` в structured metadata — `INF/config/alloy/config.alloy` (FR-022, FR-023)
- [X] T037 (R19, R25) Сначала проверить на одноразовом Grafana 11.2.0: политика `RouterManagerCommandStuck` с интервалом тишины «всегда»
  гасит отправку в `grafana-default-email` (решение владельца 2026-11-30 после неподтверждённого «contact point без интеграций», R19); две строки `command_stuck` одной
  команды дают один экземпляр оповещения. Затем
  `INF/config/grafana/provisioning/alerting/router-manager.yaml` (правило R18 дословно: интервал 10 с, `uid` источника `loki`,
  интервал тишины, политика по `alertname=RouterManagerCommandStuck`) и монтирование каталога у `grafana` в Compose (FR-011)
- [X] T038 [P] Панель `INF/config/grafana/dashboards/router-manager.json` (`uid` `router-manager`): частота опросов, доля из кэша,
  команды по статусам (`max by (status)`), p50/p95 создание → выдача и выдача → ответ, число зависших (`increase`), ошибки gRPC и
  Redis, поздние ответы (FR-024)
- [X] T039 `RM/scripts/quick-check.sh` (+ цель `rm-quick-check`): токен `router-manager-consumer`; `grpcurl` из
  `fullstorydev/grpcurl:v1.9.3` в сети стенда: `CreateCommand` роутеру эмулятора → SUCCESS через `GetCommand`; команда молчащему
  роутеру → FAILED (`TIMEOUT`) и экземпляр оповещения с её `command_id` в `/api/prometheus/grafana/api/v1/alerts`; вызов без
  токена → `Unauthenticated`; порты — через `docker compose port` — `RM/scripts/quick-check.sh`, `Makefile` (FR-011, FR-017, FR-021)
- [X] T040 [Mac] `make up PROFILES=observability` → `make rm-emulator-up` → `make rm-quick-check`, `make obs-check`; трасса опроса
  в Tempo со спанами Redis и pgx; результат — в research.md «Результаты проверок на стенде» (FR-021…FR-024)
- [X] T041 README (раздел «router-manager»: порядок запуска, примеры `grpcurl` для четырёх методов, параметры эмулятора, переменные,
  цели make), список диаграмм, `docs/definition-of-done.md` (секция-ссылка — уже в дизайне; пункты прежних секций по списку в ней) —
  `README.md`, `docs/definition-of-done.md` (FR-021)
- [X] T042 **ЧЕЛОВЕК** Снимки: панель router-manager при работающем эмуляторе, трасса опроса в Tempo, сработавшее оповещение о
  зависшей команде — в `docs/screenshots/` (DoD)

**Checkpoint**: `make check`; [Mac] T040 зелёный; README описывает запуск с нуля.

## Phase 8 (P8, необязательно): Нагрузка и сравнение

- [X] T043 Режим нагрузки эмулятора (сводка p95/p99, частота, доля из кэша) и `docs/load/router-manager-load.md`: прогон с кэшем
  и без (`ROUTER_NEG_CACHE_ENABLED=false`), нагрузка на базу по `pg_stat_statements` — `RM/emulator/load.go`, `docs/load/router-manager-load.md` (FR-027)
- [X] T044 [P] pprof на порту метрик по `ROUTER_PPROF_ENABLED`; профиль CPU под нагрузкой и выводы в отчёт — `RM/cmd/router-manager/main.go`,
  `docs/load/router-manager-load.md` (FR-027)
- [X] T045 [P] Бенчмарк горячего пути опроса до и после `sync.Pool` (`go test -bench -benchmem`), числа в отчёт — `RM/internal/routerauth/bench_test.go` (не в `adapter/in/grpc`: горячий путь опроса — проверка подписи `Verify`, у обработчика выделений почти нет), `sign.go`/`verify.go`; до: Verify 22 выделения, 1696 Б/вызов; после: 15 и 1088 Б, время не уменьшилось (медианы пяти запусков: `VerifyPoll` 907,6 → 914,5 нс, `SignPoll` 903,6 → 987,3, `Verify` 935,8 → 983,6; доминирует HMAC, подробности — `docs/load/router-manager-load.md`, раздел 2); сырые замеры `/root/.hermes/notes/iot-m6/bench-{before,after}.txt` переносятся в отчёт (FR-027)
- [X] T046 Потоковая выдача `WatchCommands` (ADR-0028, R28): выполняется задачами T082–T089; отмечается, когда все они `[X]` и сравнение с опросом внесено в `docs/load/router-manager-load.md` (FR-027)
- [X] T047 **ЧЕЛОВЕК** (необратимо) (выполнено 2026-12-04: `protos-1.1.0.jar` в Nexus, в нём `WatchCommands`; `make up` — «protos 1.1.0 уже в Nexus, файлы совпадают») Опубликовать protos 1.1.0: `make protos-up` с `PROTOS_VERSION=1.1.0` (FR-027)
- [X] T082 [Mac] (buf lint и buf breaking WIRE_JSON против контракта в HEAD — без замечаний, негативный контроль «смена типа поля» ловится; `gradle :protos:jar` → `protos-1.1.0.jar`; Go сгенерирован из этого jar через временный HTTP-каталог по пути Nexus, `go build`/`go vet` чистые; `make protos-check` против Nexus и `.env` `PROTOS_VERSION=1.1.0` — за человеком до сборки образов) Контракт: `WatchCommands` в `PR/proto/iotplatform/router/v1/router_manager.proto` и `contracts/router_manager.proto` (дословно), `protos` 1.1.0 в `protos/build.gradle.kts`; `make protos-check` (lint, `buf breaking` WIRE_JSON против 1.0.0, совместимость); Go-код — из локальной сборки jar, без публикации (FR-027, ADR-0028)
- [X] T083 (R28) Домен: порты `WakeNotifier` и `Wakeups`, `CommandService.Watch` (выдача `IssueNext` пока есть команды, затем ожидание сигнала или резервного таймера), рассылка сигналов потокам по `router_id`; тест до кода `RM/internal/domain/service/watch_test.go` (сигнал, резерв без сигнала, выдача ровно один раз двум потокам одного роутера, отмена) (FR-027)
- [X] T084 (R28) Адаптер Redis: публикация и подписка на `router:cmd:wake:v1`; тест до кода `RM/internal/adapter/out/redis/wake_it_test.go` (доставка, переподписка после паузы Redis, сообщения за разрыв теряются) — `RM/internal/adapter/out/redis/wake.go` (FR-027)
- [X] T085 gRPC: потоковый перехватчик подписи (та же проверка и одноразовость, что у унарного), обработчик `WatchCommands`, предел `ROUTER_WATCH_MAX_STREAMS`, срок жизни `ROUTER_WATCH_MAX_DURATION`; тест до кода `RM/internal/adapter/in/grpc/watch_test.go` (bufconn: команда приходит в поток, неверная подпись — `UNAUTHENTICATED`, предел, завершение по сроку) — `RM/internal/adapter/in/grpc/{agent.go,auth/router_stream.go}` (обработчик `WatchCommands` — в `agent.go`) (FR-027)
- [X] T086 Сборка сервиса: `Create` публикует сигнал после фиксации; конфигурация `ROUTER_WATCH_*` (`config.go`, тесты), метрики `router_manager_watch_streams`, `router_manager_watch_deliveries_total{trigger}`, `main.go`, `.env.example`, compose (FR-027)
- [X] T087 Эмулятор: `EMULATOR_MODE=poll|watch` (поток вместо опроса, возврат к потоку после обрыва), задержка выдачи по `created_at` команды (p50/p95/p99) в сводке `load`; тест до кода — `RM/emulator/{watch_test.go,emulator_test.go}` (код потока — `router.go`, `runWatch` и `watchOnce`), `RM/cmd/router-emulator/{config.go,config_test.go}`; в `load-check.sh` — создание команд и прогон `watch` против `poll` (FR-027)
- [X] T088 Сквозные IT на двух экземплярах: команда приходит в поток без ожидания интервала, ровно один раз; Redis на паузе — команда приходит по резервной проверке; оборванный поток — `FAILED (TIMEOUT)` — `RM/it/watch_test.go` (FR-027)
- [X] T089 Документы: README (метод, переменные, пример `grpcurl`), `docs/definition-of-done.md`, диаграммы (`diagrams/`, PNG перерендерить), `docs/load/router-manager-load.md` — сравнение с опросом (FR-027)


**Checkpoint**: `make rm-test`, `make rm-it` зелёные; отчёт `docs/load/router-manager-load.md` с числами обоих прогонов.

## Phase 9: Приёмка и converge

- [X] T048 [Mac] (выполнено 2026-12-03 на клоне 75b8965: protos-check BUILD SUCCESSFUL, rm-test/coverage/it, db-migrator:check, make check, make up с пустыми томами, rm-quick-check 7/7, obs-check «всё в порядке»; для сборки device-service в Nexus проекта скопирована avros 1.4.0) После фазы 10, на стенде из чистой копии ветки PR: Checkpoint всех фаз: `make protos-check`, `make rm-test`, `make rm-coverage`, `make rm-it`,
  `./gradlew :services:db-migrator:test`, `make check`, `make up` с пустыми томами, `make rm-quick-check`, `make obs-check` (SC-001…SC-005)
- [ ] T049 `converge` до `Converged` после T048 (замечание ревью реализации 2026-12-03: статус и результат записываются, не «не выполнялся»);
  результат — раздел «Результат converge» ниже

## Phase 10: Правки по ревью реализации (PR #9)

Ревью реализации 2026-12-03 — пять замечаний. Найдено: (1) правило `.gitignore` `out/` скрывает `RM/internal/adapter/out/{postgres,redis}`
(14 исходников не в Git; приёмка шла на рабочей копии); (2) режим PostgreSQL проверки одноразовости подписи хранится в памяти
экземпляра — подпись, принятая только в PostgreSQL, проходит повторно на соседнем и перезапущенном экземпляре (ADR-0023
принимал это как ограничение); (3) строка `command_stuck` зависит от `LOG_LEVEL`, а `WriteStuck` не возвращает ошибку записи;
(4) `GRANT` миграции выдаёт права литералу `router_manager`, роль создаётся из `ROUTER_MANAGER_DB_USER`; (5) `converge` не выполнялся.
Решения человека 2026-12-03: режим PostgreSQL — общая отметка в PostgreSQL (R27); роль в миграции — плейсхолдер Flyway, правка
применённого V1 с пересчётом контрольной суммы на стенде владельца (R26). Порядок: от малых замечаний к большому; тест
раньше кода и сначала падает; `(Rn)` — первыми. Решения — в spec.md (сессия 2026-12-03), ADR-0023, ADR-0025, ADR-0026.

- [X] T050 `.gitignore`: заменить `out/` и исключения `!**/src/main/**/out/`, `!**/src/test/**/out/` на `/out/` и `/services/*/out/`
  (каталоги артефактов IDE); `git check-ignore -v` пуст для `RM/internal/adapter/out/postgres/repository.go` и
  `RM/internal/adapter/out/redis/cache.go`, непуст для `out/x` и `services/db-migrator/out/x` — `.gitignore` (FR-025)
- [X] T051 `git status --short -uall RM/internal/adapter/out` показывает 14 файлов `??` (postgres 7, redis 7), `git status --ignored` не
  показывает `.go` под `RM/`, кроме `RM/internal/gen/` и `RM/coverage.out`; индексирует и коммитит человек — `.gitignore` (FR-025)
- [X] T052 Тест до кода (RED на старом коде): `RM/internal/observability/observability_test.go` — строка события записана при
  `LOG_LEVEL=ERROR`, `traceId` из контекста есть; `RM/internal/domain/service/event_publisher_test.go` — `WriteStuck` над писателем с
  ошибкой возвращает её, `Tick` откатывает событие (остаётся неотправленным), число записанных строк при уровне `ERROR` = числу событий (FR-010)
- [X] T053 Код: отдельный обработчик строк событий без отсечения по уровню (`NewEventHandler`), `SlogEventLog` над `slog.Handler`
  вызывает `Handle` и возвращает его ошибку — `RM/internal/observability/log.go`, `RM/internal/domain/service/event_publisher.go`,
  `RM/cmd/router-manager/main.go`, `RM/it/harness_instance_test.go` (FR-010)
- [X] T054 IT: `RM/it/stuck_test.go` `TestStuckCommandLoggedAtErrorLevel` — экземпляр с `LOG_LEVEL=ERROR` (уровень задаёт harness): молчащий
  роутер, на каждую зависшую команду в журнале экземпляра есть строка `command_stuck` с её `command_id` — `RM/it/stuck_test.go`,
  `RM/it/harness_instance_test.go` (FR-010, FR-011)
- [X] T055 (R26) Проверить на одноразовой PostgreSQL 16 и Flyway 12.11.0 подстановку `placeholders` в `GRANT … TO "${router_manager_role}"`:
  имя роли с `-` и заглавными буквами, нет значения, контрольная сумма считается по тексту до подстановки; результат — research.md R26 —
  scratch-проект вне репозитория (FR-015)
- [X] T056 Тест до кода (RED на старом коде): `DBM/src/test/java/com/github/gluhov/iotplatform/dbmigrator/MigrationTargetTest.java` — цель
  набора `router-manager` несёт плейсхолдер `router_manager_role` из `ROUTER_MANAGER_DB_USER`; без переменной —
  `IllegalArgumentException` с `ROUTER_MANAGER_DB_USER is not set`; набор `devices` без изменений (FR-015)
- [X] T057 Код: `DBM/src/main/java/com/github/gluhov/iotplatform/dbmigrator/MigrationTarget.java` (плейсхолдеры цели),
  `DBM/src/main/java/com/github/gluhov/iotplatform/dbmigrator/DbMigrator.java` (передаёт их в Flyway),
  `DBM/src/main/resources/db/migration/router-manager/V1__router_commands.sql` (GRANT на плейсхолдер, шапка соответствует тексту),
  `INF/docker-compose.yaml` (`ROUTER_MANAGER_DB_USER` у `db-migrator-router-manager`),
  `RM/internal/adapter/out/postgres/helpers_it_test.go`, `RM/it/harness_instance_test.go` (подставляют имя роли при чтении V1) (FR-015)
- [X] T058 **ЧЕЛОВЕК** (стоп до слова владельца) Пересчитать контрольную сумму V1 в `flyway_schema_history` на стенде владельца без
  пересоздания томов (`flyway_checksum.py`), затем повторный `db-migrator-router-manager` — «up to date», `validate` без ошибки;
  исключение из правила AGENTS.md о применённых миграциях — по решению владельца 2026-12-03 (FR-015)
- [X] T059 Тест до кода (RED на старом коде, (R27)): `RM/internal/adapter/in/grpc/auth/replay_guard_test.go` — отметка режима
  записывается до записи в резерв; пауза `1,5 ×` интервал при выключенном режиме; режим читается из отметки, а не из памяти экземпляра;
  устаревшее чтение (три интервала) и чтение до старта включают режим; вне режима и при исправном Redis обращений к PostgreSQL нет;
  экземпляр без ошибок Redis в режиме проверяет оба хранилища (FR-018)
- [X] T060 Тест до кода: IT адаптера `RM/internal/adapter/out/postgres/mode_it_test.go` — `Activate` ставит `pg_until` по часам PostgreSQL,
  повторный вызов не уменьшает его, `Active` возвращает остаток, нет строки — режим выключен (FR-018)
- [X] T061 Тест до кода (RED на старом коде, (R27)): `RM/it/replay_modes_test.go` `TestReplayConsistentAcrossInstances` — два экземпляра;
  подтесты `redis_unreachable_for_first_instance` (у первого экземпляра оборван прокси Redis: подпись принята через PostgreSQL, повтор
  на втором с рабочим Redis — `UNAUTHENTICATED`), `redis_paused_then_restored` (`pause` Redis, принять подпись, `unpause`, повтор на
  экземпляре, не видевшем сбоя), `restarted_instance` (новый экземпляр после принятия подписи); каждый сценарий ×5 подряд; запросы
  чтения отметки не входят в счёт SQL теста `TestRepeatedEmptyPollSkipsDatabase` (FR-018, FR-012)
- [X] T062 Миграция `DBM/src/main/resources/db/migration/router-manager/V2__router_auth_replay_mode.sql` — таблица
  `router_auth_replay_mode` и `GRANT` на плейсхолдер (`IF NOT EXISTS`) (FR-018)
- [X] T063 Код: `RM/internal/adapter/out/postgres/mode.go` (`Activate`, `Active`), `RM/internal/adapter/in/grpc/auth/replay_guard.go` (порт
  `ModeStore`, фоновое чтение, пауза, устаревшее чтение), `RM/internal/config/config.go` и `config_test.go` (`ROUTER_AUTH_MODE_POLL`,
  отказ запуска при `1,5 ×` интервал не меньше половины `ROUTER_REQUEST_TIMEOUT`), `RM/cmd/router-manager/main.go` (цикл чтения),
  `INF/docker-compose.yaml`, `.env.example` (`ROUTER_AUTH_MODE_POLL=500ms`) — владелец compose и `.env.example` — этот пакет (FR-018)
- [X] T064 Диаграммы: `diagrams/rm-poll-empty-sequence.mmd` (отметка до резерва, пауза, фоновое чтение, общий режим),
  `diagrams/component-router-manager.mmd` (`router_auth_replay_mode`); перерендерить PNG и просмотреть (FR-018)
- [X] T065 (числа из прогона 2026-12-03 на рабочей копии: unit 460, покрытие 92,4 %, IT 62; T066 перепроверит на чистой копии) README (раздел «router-manager»: общий режим и `ROUTER_AUTH_MODE_POLL`, `command_stuck` вне `LOG_LEVEL`, роль в миграции,
  чистая копия) и `docs/definition-of-done.md`; числа тестов и покрытия — из отчётов сборки после T066 — `README.md`,
  `docs/definition-of-done.md` (FR-025)
- [X] T066 [Mac] (выполнено 2026-12-03 на клоне коммита 20752c9: generate, rm-test `-count=1`, rm-coverage 92,4 %, vet, rm-it (62), make check, db-migrator:check, миграции V1–V2 с `rm-custom`; стенд `make up PROFILES=observability` под `COMPOSE_PROJECT_NAME=iot-rm66` с пустыми томами, `make rm-quick-check` — 7 шагов OK, повторный прогон миграций — `applied 0`; стенд и клон убраны. Ограничение чистого стенда: `device-service` привязан к `avros 1.4.0`, а `make up` публикует только текущую `1.5.0` — на пустом Nexus он не собирается, для проверки в Nexus проекта скопированы выпущенные артефакты из Nexus стенда) Checkpoint фазы на чистой копии ветки (после пуша владельцем): `git clone` ветки в пустой каталог → `make rm-generate`,
  `make rm-test`, `make rm-coverage`, `make rm-it` (`-count=1`), `./gradlew :services:db-migrator:check`, `make check`; одноразовая база
  с `ROUTER_MANAGER_DB_USER=rm-custom` (`router-manager-db-init`, `db-migrator-router-manager`): миграции V1–V2 проходят,
  `has_table_privilege('rm-custom', …)` выдано; затем `make up` с пустыми томами, `make rm-quick-check`, повторный `make up` миграции не меняет (FR-015, FR-018, FR-025)

**Checkpoint**: чистая копия ветки собирается (`make rm-test`), все тесты фазы падали на прежнем коде и проходят; `make rm-it` зелёный;
миграции проходят с произвольным именем роли; переменная `ROUTER_AUTH_MODE_POLL` назначена в `.env.example`; `converge` — Phase 9.

## Результат converge

Выполнен 2026-12-03 на коммите 75b8965 (аудит трёх блоков: FR-001…FR-026, SC-001…SC-005, Constitution I–VII, соглашения AGENTS.md; находки перепроверены вручную, две сняты при проверке, T073 снята при реализации). Дописана Phase 11 (T067–T077), все задачи выполнены: две находки HIGH (T067–T070), MEDIUM (T071–T075), два решения владельца (T076, T077). FR-027 (T043–T047) не выполнялся — «Дополнительно» в задании. Повторный аудит (T078) на f0598f5: CRITICAL/HIGH нет; закрыты T079–T081 (срок SC-004 от выдачи, тест таймаута `ReportResult`, пауза после отметки режима до первого чтения). Остаются без правок: F-B-3 (MEDIUM, `command_stuck` без `traceId`/спана — у фонового прохода спана нет), F-B-5 (MEDIUM, проверка `DELETE` на `router_commands` только на стенде, не в IT) и LOW (F-A-3, F-B-6, F-B-9…F-B-11, F-C-04). Статус: **Converged**, проверено 2026-12-04 на чистой копии 408bf5f: `rm-test`/`rm-it`/`rm-coverage` (473 / 64 / 92,5 %), `rm-quick-check` 7/7 за 86 с (оповещение и FAILED (TIMEOUT) в пределах SC-004), `obs-check`, повтор миграций «applied 0», в журналах экземпляров ERROR=0.

Повторный `converge` по FR-027 (T043–T047, T082–T089) 2026-12-04 на чистом клоне коммита d69eee6: `make rm-generate`, gofmt, vet, unit `-race -count=1` (240 верхнего уровня, 0 FAIL), `make rm-coverage` 93,2 %, `make check`, `bash -n` по всем `*.sh`; интеграционный прогон `-race -count=1 -tags integration` красный в двух из трёх запусков из-за двух нестабильных unit-тестов (разные в разных запусках), третий зелёный (305 верхнего уровня, 0 FAIL). Статус на 2026-12-04: Phase 12 (T090–T096) выполнена целиком (unit 569 / 241 верхнего уровня, покрытие 93,2 %, три интеграционных прогона подряд 307 / 0 FAIL; T094 и T095 — документы исправлены по решению владельца). Повторный `converge` на чистом клоне коммита 3a8056c (после Phase 12): `make rm-generate`, gofmt, vet (с тегом и без), unit `-race -count=1` — 241 верхнего уровня, 0 FAIL, `make rm-coverage` 93,2 %, `make check`, `bash -n`, интеграционный прогон `-race -count=1 -tags integration` — 307 верхнего уровня, 0 FAIL (четвёртый зелёный подряд после правок T091); повторный аудит исполнителем: CRITICAL/HIGH нет, из четырёх находок две сняты (литерал `Settings{Mode: ModeWatch}` в `load_test.go` не проходит валидацию, `spec.md` FR-020 не перечисляет переменные эмулятора исчерпывающе и до FR-027), две исправлены (запись прогона после Phase 12; `EMULATOR_WATCH_STREAM_TIMEOUT` в `docs/definition-of-done.md`). Статус: **Converged** по FR-027 (T043–T047, T082–T089, Phase 12); не проверялись смена мастера Redis через Sentinel для потока, интервал резерва не меньше TTL кэша отдельным прогоном и полный прогон `rm-load` после защиты `RM_LOAD_CONFIRM_DISPOSABLE`. Аудит тремя исполнителями заменён двумя (блоки A, B), каждая находка перепроверена вручную: из 21 находки исполнителей в задачи вошли четыре (T092, T093, T095, T096 и часть T094 — всего пять задач с их участием), ещё две найдены мной при сверке с конституцией (T090) и в интеграционном прогоне (T091); остальные находки сняты (ложные: «второй экземпляр не поднимается» — `deploy.replicas: 2` у `router-manager`; «срок потока больше `ROUTER_REQUEST_TIMEOUT` не проверен» — у потока нет унарного перехватчика срока, `RequestTimeout` ограничивает только проверку подписи при открытии, и это покрыто `TestWatchCommandsSignatureCheckIsBoundedByRequestTimeout`; `RM_LOAD_*` вне `.env.example` — у `quick-check.sh` тот же приём `RM_CHECK_SLACK`) или приняты без задачи (токен в аргументах `docker run` на одноразовом стенде).

## Dependencies & Execution Order

T001–T004 → T005 (ЧЕЛОВЕК) → T011 (генерация берёт protos 1.0.0 из Nexus). P2 (T006–T010) параллельно P3 (T012–T018). P4 после P3
и T008. P5 после T015. P6 после P4, P5 и T010. P7 после P6. Внутри фаз — тест раньше кода. T042 — после T040. P10 после P7: T050 → T051; T052 → T053 → T054; T055 → T056 → T057 → T058 (после слова владельца); T059, T060, T061 → T062 → T063 → T064; T065 → T066 после всех; Phase 9 — после P10 и пуша.

## Implementation Strategy

MVP — P1–P6 (контракт, сервис, эмулятор, IT: User Story 1–4 без стенда), затем P7 (стенд, оповещение, панель). P8 — после
приёмки основной части, по решению владельца.

## Phase 11: Convergence

Находки `converge` от 2026-12-03 (аудит кода против spec, plan, tasks и конституции; каждая находка перепроверена вручную по коду).
Не выполнялось: FR-027 и T043–T047 (необязательная часть, «Дополнительно» в задании). Сняты после проверки: отсутствие `DELETE` на
`router_commands` и `router_command_events` проверено на стенде с `ROUTER_MANAGER_DB_USER=rm-custom` (T066), `traceId` у `command_stuck`
невозможен — проход не связан с запросом.

- [X] T067 (2026-12-03: unit RED — три неканоничные записи принимались, GREEN после T068; IT `TestReplayWithNonCanonicalSigRejected` зелёный в полном прогоне) Тест до кода (RED на старом коде): `RM/internal/routerauth/verify_test.go` — `sig` с ненулевыми неиспользуемыми битами последнего символа
  (та же подпись другой записью: для 32 байт в base64url без паддинга их 2, вариантов записи 4) отвергается `ErrFormat`; каноничная подпись эмулятора
  проходит; IT `RM/it/auth_test.go` — повтор принятого запроса с другой записью `sig` → `UNAUTHENTICATED` (FR-018, SC-005) (contradicts)
- [X] T068 Код: `RM/internal/routerauth/verify.go` — каноничная запись `sig` проверяется так же, как у `nonce` (перекодирование равно исходной строке)
  (FR-018, SC-005) (contradicts)
- [X] T069 Тест до кода (RED на старом коде): `RM/cmd/router-manager/main_test.go` — проход, который не возвращается, прерывается по сроку
  `ROUTER_REQUEST_TIMEOUT`, следующий такт выполняется (Constitution IV: у каждого исходящего вызова есть тайм-аут) (missing)
- [X] T070 Код: `RM/cmd/router-manager/main.go` (`every` передаёт проходу контекст со сроком) и такой же цикл в `RM/it/harness_instance_test.go`
  (Constitution IV) (missing)
- [X] T071 (2026-12-03: тест `TestRouter_CallTimeoutReleasesHungPoll`, `EMULATOR_CALL_TIMEOUT=5s`) [P] Срок вызова эмулятора: тест до кода `RM/emulator/emulator_test.go` (сервер молчит — `PollCommand` и `ReportResult` возвращаются по сроку),
  затем `RM/emulator/router.go`, `settings.go`; переменная `EMULATOR_CALL_TIMEOUT` — `.env.example`, `INF/docker-compose.yaml`, README 24.4
  (Constitution IV, FR-020) (missing)
- [X] T072 (2026-12-03: `KEYCLOAK_JWK_REFRESH_INTERVAL=1h`, нулевой интервал — ошибка конструктора) [P] Интервал обновления JWKS из окружения: тест до кода `RM/internal/config/config_test.go`, затем `config.go`, `internal/adapter/in/grpc/auth/jwt.go`
  (убрать `time.Hour`); переменная `KEYCLOAK_JWK_REFRESH_INTERVAL` — `.env.example`, `INF/docker-compose.yaml`, README 24.5 (Constitution IV, FR-017) (contradicts)
- [X] T073 (СНЯТА при проверке: `raw` отвергает пустое значение раньше `boolean`, `TestLoad_EmptyVariableIsNamedInError` покрывает `ROUTER_NEG_CACHE_ENABLED`; код не менялся) [P] Пустой `ROUTER_NEG_CACHE_ENABLED` — ошибка запуска, не молчаливое `false`: тест до кода `RM/internal/config/config_test.go`,
  затем `config.go` (`boolean` для обязательных переменных) (FR-012, plan: значение по умолчанию `true`) (contradicts)
- [X] T074 (2026-12-03: `TestMorePendingFlag` сверяет порядок команд) [P] Тест выдачи по порядку создания: `RM/internal/adapter/out/postgres/repository_it_test.go` `TestMorePendingFlag` сверяет `command_id` выданных
  команд с порядком создания, а не только `more_pending` (FR-006) (partial)
- [X] T075 (2026-12-03: `TestCreateClearsNoneKeyAndBumpsGeneration`) [P] IT после `CreateCommand` ключ `router:cmd:none:v1:{routerId}` удалён и поколение роутера изменилось: `RM/it/negative_cache_test.go`
  или новый тест рядом (FR-004) (partial)
- [X] T076 (выполнено 2026-12-03: quick-check.sh: один общий срок `ROUTER_COMMAND_SENT_TIMEOUT` + 60 с от выдачи для FAILED и оповещения (решение владельца: ужесточить проверку); `bash -n` чист, прогон на стенде ждёт) **ЧЕЛОВЕК** (решение) Допуск `RM/scripts/quick-check.sh` шире SC-004: ожидание `FAILED` до `ROUTER_COMMAND_SENT_TIMEOUT` + 10 + 10 + 30 с, оповещения —
  ещё 90 с после него (всего до ~200 с), SC-004 — не позже `ROUTER_COMMAND_SENT_TIMEOUT` + 60 с. Решить: ужесточить проверку до SC-004 или поправить SC-004
  (документ меняется только с согласия владельца) (SC-004) (partial)
- [X] T077 (выполнено 2026-12-03: условие добавлено в spec.md (Clarifications, FR-018), research.md R27, ADR-0023 (решение владельца: уточнить документы); код не менялся) **ЧЕЛОВЕК** (решение) Пауза `1,5 × ROUTER_AUTH_MODE_POLL` в коде (`replay_guard.go` `activate`) ставится только когда режим до записи отметки был
  выключен; в spec.md (FR-018, Clarifications), research.md R27 и ADR-0023 написано без этого условия. Решить: уточнить документы («если режим не был
  включён по отметке») или ставить паузу всегда (цена — задержка каждого вызова на сбое Redis) (FR-018) (contradicts)
- [X] T079 [P] `RM/scripts/quick-check.sh`: отсчёт срока SC-004 до `PollCommand` (`sent_at` на сервере ставится в выдаче), а не после `GetCommand` — находка повторного аудита F-B2-2 (SC-004) (partial)
- [X] T080 [P] `RM/emulator/emulator_test.go` `TestRouter_CallTimeoutReleasesHungReport`: зависший `ReportResult` прерывается по `EMULATOR_CALL_TIMEOUT`, опросы продолжаются — находка F-C2-01 (T071) (partial)
- [X] T081 (решение владельца 2026-12-03: ставить паузу в коде; три теста в `replay_guard_test.go` красные до правки, правка `replay_guard.go` `activate` (`confirmed`, `ownUntil`), формулировки в spec.md, research.md R27, ADR-0023) Пауза `1,5 × ROUTER_AUTH_MODE_POLL` не ставится, когда режим считается включённым без прочитанной отметки (до первого чтения и при трёх интервалах без чтения: `replay_guard.go` `inPostgresModeLocked`); обоснование «отметка уже видна всем» верно только для прочитанной отметки. Окно не больше `ROUTER_AUTH_MODE_POLL` после старта или затяжного сбоя PostgreSQL. Решить: ставить паузу и в этих состояниях (правка кода: пауза, если режим включён не по прочитанной отметке) или переписать обоснование в spec.md, research.md R27, ADR-0023 (находка повторного аудита F-B2-1, FR-018) (partial)
- [X] T078 [Mac] Повторный `converge` на чистой копии ветки после пуша Phase 11: `make rm-test`, `make rm-it` (`-count=1`), `make rm-quick-check` со сроком SC-004, затем аудит; зелёный — `Converged`

## Phase 12: Convergence (FR-027)

Находки `converge` от 2026-12-04 по FR-027 (чистый клон d69eee6, два read-only исполнителя, находки перепроверены по коду и сырым файлам прогонов).

- [X] T090 (выполнено 2026-12-04: RED — `TestFleetWatch_SilentStreamIsAbortedByStreamTimeout` ждал опроса 5 с и не дождался, `TestNewFleet_RejectsBadSettings/срок_потока_0_в_режиме_watch` и три теста `config_test.go` красные; GREEN после кода; `EMULATOR_WATCH_STREAM_TIMEOUT=11m` добавлена в `.env.example`, compose, README 24.4 и 24.11 — в `.env` владельца ключа нет) Тест до кода (RED): `RM/emulator/router_test.go` — сервер открывает поток `WatchCommands` и молчит: поток прерывается по сроку, роутер возвращается к опросу и открывает поток заново; затем `RM/emulator/router.go` (`watchOnce`: контекст потока со сроком), `settings.go` (обязательная переменная `EMULATOR_WATCH_STREAM_TIMEOUT` больше `ROUTER_WATCH_MAX_DURATION`, без значения по умолчанию), `RM/cmd/router-emulator/config.go`, `.env.example`, `INF/docker-compose.yaml`, README 24.4 и 24.11. Сейчас `stream.Recv()` в `watchOnce` не имеет срока: сервер, молча потерявший соединение, держит роутер эмулятора вечно (Constitution IV: «У каждого исходящего вызова есть тайм-аут»; тот же приём, что T071/T080 для `PollCommand` и `ReportResult`) (contradicts, HIGH)
- [X] T091 [P] (выполнено 2026-12-04: `watch_test.go` — RED детерминированный (задержка первой проверки базы 40 мс в заглушке: `watch_deliveries{fallback} = 0, want 1`), GREEN после `open`, ожидающего первой проверки; `emulator_test.go` — RED получить не удалось (задержка возврата ответа заглушкой при шести зёрнах генератора не вызывала расхождения), механизм установлен по коду, условие ожидания теста дополнено ожиданием счётчика эмулятора; после правок три интеграционных прогона подряд зелёные (307 тестов верхнего уровня, 0 FAIL), `-race -count=30` пакета `domain/service` зелёный) Нестабильные тесты: `RM/internal/domain/service/watch_test.go` — `open` не ждёт первой проверки базы, тесты `TestWatchFallbackDeliversCommandWithoutSignal` и `TestWatchNotify…` опираются на паузу 5 мс (`expectNone`): при задержке старта горутины команду выдаёт `initial`, а не `fallback`/`notify` (наблюдалось: `watch_deliveries{fallback} = 0, want 1` в одном из трёх интеграционных прогонов); `RM/emulator/emulator_test.go` `TestFleet_FailureAndSilentRatesWithin5Percent` — счётчик `router_emulator_reports_total{outcome=failed}` читается сразу после того, как заглушка приняла последний ответ, и до возврата вызова у эмулятора (наблюдалось: 109 вместо 110; тест из прежних фаз). Тест до кода: детерминированный (вход, держащий старт потока / ответ заглушки до проверки), затем ожидание готовности вместо пауз; доказательство — `-race -count=` под нагрузкой и три зелёных интеграционных прогона подряд (в изоляции, 320 повторов обоих пакетов под нагрузкой, падение не воспроизводится — механизм установлен по коду, не по воспроизведению) (FR-025: `go test -race ./...` проходит, FR-027) (partial, MEDIUM)
- [X] T092 [P] (выполнено 2026-12-04: без `RM_LOAD_CONFIRM_DISPOSABLE=yes` скрипт отказывается до любых действий над стендом — проверено до правки (скрипт шёл дальше к `pg_stat_statements`, RED) и после (отказ с именем проекта Compose, стенд не тронут, GREEN); `bash -n` под `/bin/bash` 3.2 чист, `make help` и README 24.12 и `docs/load` обновлены) `RM/scripts/load-check.sh`: `TRUNCATE router_commands CASCADE` перед прогонами выдачи выполняется на любом стенде без подтверждения — по образцу `make backup-check CONFIRM=yes` (AGENTS.md: цель, удаляющая данные, — только под своим `COMPOSE_PROJECT_NAME` и с подтверждением): без `RM_LOAD_CONFIRM_DISPOSABLE=yes` скрипт выходит в начале с названным именем проекта; описание в заголовке скрипта, `make help`, README 24.12 (FR-027) (partial, MEDIUM)
- [X] T093 (исправлено 2026-12-04 до записи фазы: в таблице насыщения `docs/load/router-manager-load.md` строка «кэш включён, лишние сервисы остановлены» содержала числа прерванного прогона с полным стендом (1293,4 / 13 980 / 1,19 с / 6020 / 1562,7 мс), которых нет в сохранённых файлах; заменено числами `run-B-2000-quiet-stand/summary-cache-on.txt` и `db-cache-on.txt`: 952,4 / 10 752 / 2,44 с / 7294 / 3665,2 мс; формулировки «без потерь» и ссылка на `ps` уточнены) Числа документа — только из сохранённых результатов прогона (FR-027, AGENTS.md: числа в документах — из отчётов) (contradicts)
- [X] T094 (выполнено 2026-12-04 по решению владельца: метрики дописаны в `spec.md` FR-022) **ЧЕЛОВЕК** (решение) `spec.md` FR-022 перечисляет метрики и не содержит `router_manager_watch_streams` и `router_manager_watch_deliveries_total{trigger}`, которые есть в коде, ADR-0028 и README 24.11. Решить: дописать их в FR-022 (документы меняются только с согласия владельца) (FR-022, FR-027) (partial, LOW)
- [X] T095 (выполнено 2026-12-04 по решению владельца: правлены строки T045, T085, T087 и ADR-0028 («значение стенда — 5 с из `.env.example`, значения по умолчанию в коде нет»); код не менялся) **ЧЕЛОВЕК** (решение) Расхождения формулировок документов с кодом и числами: `tasks.md` T045 «время то же» против `docs/load` раздел 2 (медиана `Sign` +9,3 %, `Verify` +5,1 %, `VerifyPoll` +0,8 %); T085 называет `RM/internal/adapter/in/grpc/watch.go`, T087 — `RM/emulator/watch.go` (кода нет: поток — в `agent.go` и `router.go`); ADR-0028 «по умолчанию 5 с» при отсутствии значения по умолчанию в коде (5 с — значение `.env.example`). Решить, какие строки поправить (FR-027) (contradicts, LOW)
- [X] T096 [P] (выполнено 2026-12-04: добавлен `TestWakeSignalPublishedWhileSubscriptionIsDownIsLost` — сигнал, опубликованный после остановки приёма сигналов экземпляра, не приходит после восстановления подписки, новый приходит; проверка существующего поведения, поэтому красной до кода не была; настоящий разрыв сети в окне подписки детерминированно не воспроизводится, текст T084 не менялся) `RM/internal/adapter/out/redis/wake_it_test.go`: T084 называет «сообщения за разрыв теряются», `TestWakeResubscribesAfterRedisPause` только сливает канал после паузы и не проверяет, что сообщение, отправленное во время разрыва, подписчик не получит (потерю без подписчиков проверяет `TestWakePublishWithoutSubscribersIsLost`); добавить проверку или поправить текст T084 (FR-027) (partial, LOW)

## Phase 13: Ревью глазами преподавателя (FR-027)

Находки ревью `teacher-code-review` 2026-12-04 по коду потока `WatchCommands` (классы B, D, E; код читался, не запускался).

- [X] T097 (выполнено 2026-12-04: RED — `TestWatchCommandsClosesStreamWhenClientDoesNotRead` и `TestWatchCommandsClosesStreamWhenClientDiesWithoutClosingConnection` не дожидались закрытия потока за 10 с, три теста `config_test.go` красные; GREEN после кода: срок отправки `sendWithTimeout` в `RM/internal/adapter/in/grpc/agent.go`, `keepalive.ServerParameters` в `server.go`, переменные `ROUTER_WATCH_SEND_TIMEOUT`, `ROUTER_GRPC_KEEPALIVE_TIME`, `ROUTER_GRPC_KEEPALIVE_TIMEOUT` без значений по умолчанию, в `.env.example`, compose, README 24.11) Роутер, умерший без закрытия соединения, и клиент, не читающий поток, не держат поток и место под него до `ROUTER_WATCH_MAX_DURATION` и не забирают команды роутера (Constitution IV, FR-027, ADR-0028) (missing)
- [X] T098 (выполнено 2026-12-04: ограничения вынесены в README 24.11, ADR-0028 и `docs/load`; код не менялся по решению владельца) Не доработано и записано как ограничение необязательной части: нет разброса срока жизни потока и резервной проверки (синхронные волны после рестарта); резервная проверка без негативного кэша (до 2000 запросов/с на 10 000 потоков); метрики потока не на панели Grafana, нет оповещения на недоступность Pub/Sub; не проверялись смена мастера Redis через Sentinel и интервал резерва не меньше TTL кэша отдельным прогоном (FR-027) (partial, LOW–MEDIUM)

Проверка после T097 (2026-12-04, рабочая копия): gofmt, vet (с тегом и без), unit `-race -count=1` — 244 верхнего уровня (588 с подтестами), 0 FAIL, покрытие 93,7 %, `make check`; интеграционный прогон `-race -count=1 -tags integration` три раза подряд — 310 верхнего уровня, 0 FAIL (первый запуск был красным из-за теста `TestWatchStreamEndsWithOKAtMaxDuration`: его срок потока 1 с нарушал новую проверку конфигурации, значения теста исправлены). Повторный `converge` по Phase 13 на чистом клоне коммита f8bc2d4: `make rm-generate`, gofmt, vet (с тегом и без), unit `-race -count=1` — 244 верхнего уровня, 0 FAIL, `make rm-coverage` 93,7 %, `make check`, `bash -n`, интеграционный прогон `-race -count=1 -tags integration` два раза подряд — 310 верхнего уровня, 0 FAIL; аудит исполнителем: CRITICAL/HIGH/MEDIUM нет, три LOW закрыты (кейсы конфигурации с пустым значением, `KEEPALIVE_TIMEOUT=0s` и нарушением порядка по сумме; ожидания со сроком в тесте умершего клиента; в README «не проверялись на стенде» названы срок отправки и проверка живости клиента), точечный прогон `-race -count=5` по затронутым тестам зелёный. Статус: **Converged** по FR-027 с Phase 13. Не проверялось: срок отправки на стенде (только unit на соединении в памяти), пункты T098. После коммита на одноразовом стенде (ВМ 16 ГБ, 10 ядер, коммит 8e60bf4) выполнены `rm-quick-check` — 7 из 7, проверка живости клиента (замороженный эмулятор, потоки 5 → 0 за 42 с при ожидаемых 40 с) и `rm-load` на 2000 роутерах с кэшем и без (`docs/load/router-manager-load.md`, раздел 7).
