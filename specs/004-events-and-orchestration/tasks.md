# Задачи: события и API-оркестратор

Отметки отражают только подтверждённое выполнение; цель Converged — после реализации и фактических проверок.

## Проверки сценариев восстановления

- [X] R10-01 (T009, T012, T017) Насыщать по одной из четырёх зависимостей: проверить независимые тайм-ауты, breakers и лимиты, поток синхронных клиентов вне event loop. Исчерпать лимит запуска → 429, Retry-After и ноль UpdateAccepted.
- [X] R10-02 (T001, T016) Два экземпляра конкурируют за ключ или устройство. После конфликта DCB проверить перечитывание: один ID для повтора, 409 для другой цели/устройства по ключу и для другого ключа на занятом устройстве.
- [X] R10-03 (T013, T016) Задержать SET после 202: CREATE только после APPLIED с сохранённой прежней версией. REJECTED → FAILED, истечение заданного срока → MANUAL_REVIEW, рестарт срок не продлевает.
- [X] R10-04 (T016) Потерять ответ CREATE: найти команду по request_id, проверить сохранённый commandId и переход к EVENT без второго CREATE. Не найдено к сроку → ручная сверка.
- [X] R10-05 (T016) Потерять ответ EVENT и перезапустить worker: 404 → совпадение в истории, постоянный 404, несовпадение, доказанный отказ публикации. Только последний сценарий начинает CANCEL.
- [X] R10-06 (T013) Проверить RESTORE после чужой смены версии и возврата к тому же значению: CAS-конфликт, без перезаписи. Отдельно — повтор stepId и восстановление null.
- [X] R10-07 (US2, до включения отправителя) Сначала IT events-collector-service: аудит нового deviceId без снимка присутствует в истории, нет outbox и DeviceInfo, следующая телеметрия проходит. Затем отделить аудит после валидации до создания outbox, подтвердить offset после истории.
- [X] R10-08 (US1) Проверить смену версии и семейства браузера, флаги cookie, logout во время refresh, отказ Keycloak после удаления сессии. Проверить Redis и Set-Cookie, а не только статус.
- [X] R10-09 (T019) Выйти после старта и возобновить сагу с истёкшим сервисным JWT: новая авторизация по audience, тот же traceId вплоть до CancelCommand.
- [X] R10-10 (T001) Перезапустить обработчик с незакрытым шагом: состояние из журнала Axon, позиция из TokenStore, команда из router-manager, нет повторной отправки.

**Проверки реализации:** адресные IT владельцев и сквозные сценарии T016/T020; R10-01…R10-10 подтверждены тестами и стендовыми проверками (см. «Результат converge»). T021 выполнена: опубликованы `avros 1.6.0`, `protos 1.2.0`, `device-service-client 1.1.0`, `event-service-client 1.0.0`; тег `avros/v1.6.0` отправлен.

## Фаза 1. Основание

- [X] T001 [P] (R1) Проверить Axon/DCB, два ключа и два экземпляра, постоянство token store и restart в `services/api-orchestrator/src/test/java/com/github/gluhov/iotplatform/orchestrator/it/ItAxonRecoveryTest.java` (FR-007). AC-01: сохранить `deviceId` и `targetVersion` значениями в одном `UpdateAccepted`; после 202 остановить процесс до `AttemptStarted` SET и возобновить без повторного POST и пользовательской сессии с той же `operationId`; подтвердить ровно одну попытку SET с исходной версией. После `AttemptStarted` исход неизвестен — сверка без повтора.
- [X] T002 [P] (R2) Проверить Avro FULL, старый UNKNOWN и маршрутизацию журнала через Proxy в `avros/avro/device-info.avsc`, `services/device-collector-service/src/test/java/com/github/gluhov/iotplatform/devicecollector/it/ItAgentChangeRoutingTest.java` (FR-007, FR-008).
- [X] T003 [P] (R3) Проверить ClickHouse FINAL, тайм-ауты и distinct ID в `services/event-service/src/test/java/com/github/gluhov/iotplatform/eventservice/it/ItEventReadTest.java` (FR-001).
- [X] T004 [P] (R4) Подтвердить токены, исходы logout и применение конфигурации к уже существующему realm в `infrastructure/config/keycloak/iot-platform-realm.json`, `services/api-orchestrator/src/test/java/com/github/gluhov/iotplatform/orchestrator/it/ItSessionTest.java` (FR-004, FR-005, FR-010).
- [X] T005 [P] (R5) Проверить Boot/Resilience4j, контракты клиентов, отсутствие блокировки и перенос traceId в `services/api-orchestrator/build.gradle.kts`, `services/api-orchestrator/src/test/java/com/github/gluhov/iotplatform/orchestrator/it/ItOrchestrationTraceTest.java` (FR-003, FR-009, FR-011).
- [X] T006 Завести подпроекты, тестовые harness и генерацию OpenAPI DTO/интерфейсов в `settings.gradle.kts`, `services/event-service-client/src/main/openapi/event-service.yaml`, `services/api-orchestrator/src/main/openapi/api-orchestrator.yaml`, `services/event-service/build.gradle.kts`; обновить COPY манифестов всех Gradle Dockerfile (FR-001, FR-002, FR-003, FR-010, FR-012).

**Checkpoint:** R1–R5 с выводом, локальная сборка и генерация; человек утвердил дизайн и согласовал вопрос конституции.

## Фаза 2. US1 — доступ к платформе

- [X] T007 [US1] Написать матрицу реального JWT, login/refresh/logout, CSRF, 401/403, refresh гонка, Redis fail closed и проверку ArchUnit в `services/api-orchestrator/src/test/java/com/github/gluhov/iotplatform/orchestrator/it/ItSessionTest.java` и `services/api-orchestrator/src/test/java/com/github/gluhov/iotplatform/orchestrator/ArchitectureTest.java` (FR-003, FR-004, FR-005, FR-012).
- [X] T008 [US1] Реализовать хранилище сессий, CAS refresh/logout, токены и роли, границы ресурсов в `services/api-orchestrator/src/main/java/com/github/gluhov/iotplatform/orchestrator/adapter/out/session/RedisSessionAdapter.java`, `services/api-orchestrator/src/main/java/com/github/gluhov/iotplatform/orchestrator/adapter/in/http/SessionController.java`, `infrastructure/config/keycloak/iot-platform-realm.json` (FR-003, FR-004, FR-005).
- [X] T009 [US1] Закрепить time budget, rate limit и resilience в `services/api-orchestrator/src/main/java/com/github/gluhov/iotplatform/orchestrator/config/ResilienceConfiguration.java`; тесты 429, открытый breaker, насыщение, timeout и отсутствие повтора записи в `services/api-orchestrator/src/test/java/com/github/gluhov/iotplatform/orchestrator/it/ItResilienceTest.java` сначала RED (FR-009).

**Checkpoint:** `./gradlew :services:api-orchestrator:check`, сессия в Redis и реальные JWT в IT.

## Фаза 3. US2 — события и составное чтение

- [X] T010 [US2] Дополнить тесты чтения, Kafka ack/outage, реального JWT и деградации в `services/event-service/src/test/java/com/github/gluhov/iotplatform/eventservice/it/ItEventReadTest.java`, `services/event-service/src/test/java/com/github/gluhov/iotplatform/eventservice/it/ItEventPublishTest.java`, `services/api-orchestrator/src/test/java/com/github/gluhov/iotplatform/orchestrator/it/ItDeviceWithEventsTest.java` (FR-001, FR-002, FR-005, FR-006, FR-012).
- [X] T011 [US2] Реализовать API First, проверку прав, ClickHouse SELECT и Kafka write в `services/event-service/src/main/java/com/github/gluhov/iotplatform/eventservice/adapter/in/http/EventsController.java`, `services/event-service/src/main/java/com/github/gluhov/iotplatform/eventservice/adapter/out/clickhouse/ClickHouseEventReader.java`, `services/event-service/src/main/java/com/github/gluhov/iotplatform/eventservice/adapter/out/kafka/KafkaEventPublisher.java`; диапазон `[from,to)`, максимум 31 день/100 строк, default 50 через окружение (FR-001, FR-002, FR-005).
- [X] T012 [US2] Подключить сгенерированные клиенты и составное чтение в `services/api-orchestrator/src/main/java/com/github/gluhov/iotplatform/orchestrator/domain/service/ReadDeviceWithEvents.java`, `services/api-orchestrator/src/main/java/com/github/gluhov/iotplatform/orchestrator/adapter/in/http/DeviceController.java`; UI не получает сырой payload или ложный пустой список (FR-003, FR-006, FR-009).

**Checkpoint:** `./gradlew :services:event-service:check :services:api-orchestrator:check`.

## Фаза 4. US3 — сага и компенсации

- [X] T013 [US3] Написать тесты apply/restore, повтор, несовпадение владельца версии, удалённое устройство, и для router-manager гонку Poll/Watch vs Cancel, повтор Cancel и lookup, JWT отрицательные случаи; `services/device-collector-service/src/test/java/com/github/gluhov/iotplatform/devicecollector/it/ItAgentChangeRoutingTest.java`, `services/router-manager/it/cancel_command_it_test.go` (FR-005, FR-007, FR-008, FR-012).
- [X] T014 [US3] Связать `DeviceInfo` с apply/restore через Kafka и журнал на primary; новые миграции в `services/db-migrator/src/main/resources/db/migration/devices/V4__device_agent_changes.sql`, контракт в `services/device-service-client/src/main/openapi/device-service.yaml`, владелец в `services/device-collector-service/src/main/java/com/github/gluhov/iotplatform/devicecollector/domain/service/ApplyAgentVersionChange.java`. Порт чтения по `(deviceId,stepId)` без прав записи; `firmwareVersion` не меняется (FR-007, FR-008).
- [X] T015 [US3] Добавить `COMMAND_STATUS_CANCELLED=5`, Find/Cancel и миграцию `services/db-migrator/src/main/resources/db/migration/router-manager/V3__cancel_router_command.sql`; `protos/proto/iotplatform/router/v1/router_manager.proto`, `services/router-manager/internal/domain/service/cancel_command.go`; проверить обратную совместимость, полную авторизацию и гонку за одну строку (FR-005, FR-008).
- [X] T016 [US3] Проверить успех, отказ каждого шага, потерянные ack, конкурентную идемпотентность, restart и ручную сверку в `services/api-orchestrator/src/test/java/com/github/gluhov/iotplatform/orchestrator/domain/service/AgentUpdateSagaTest.java`, `services/api-orchestrator/src/test/java/com/github/gluhov/iotplatform/orchestrator/it/ItAxonRecoveryTest.java` (FR-007, FR-008, FR-012). Включить AC-01: остановка после 202 до `AttemptStarted` SET, возобновление той же `operationId` без POST и сессии, ровно одна попытка SET с `targetVersion` из `UpdateAccepted`; после `AttemptStarted` — только чтение/сверка неизвестного исхода, без повторной отправки.
- [X] T017 [US3] Реализовать хранилище и worker Axon, REST start/status, обратные компенсации и дедлайны в `services/api-orchestrator/src/main/java/com/github/gluhov/iotplatform/orchestrator/adapter/out/axon/AxonOperationStore.java`, `services/api-orchestrator/src/main/java/com/github/gluhov/iotplatform/orchestrator/domain/service/AgentUpdateSaga.java`, `services/api-orchestrator/src/main/java/com/github/gluhov/iotplatform/orchestrator/adapter/in/http/AgentUpdatesController.java` (FR-007, FR-008, FR-009).

**Checkpoint:** `make avros-check`, `make protos-check`, `make rm-test`, `make rm-it`, целевые `check` четырёх Java-сервисов.

## Фаза 5. Стенд и приёмка

- [X] T018 Описать сетевой доступ, realm, Axon volume, роли, двухэтапные образы и новый smoke target в `infrastructure/docker-compose.yaml`, `.env.example`, `Makefile`, `services/event-service/Dockerfile`, `services/api-orchestrator/Dockerfile` (FR-010).
- [X] T019 [P] Сделать RED/USE приложений и журналы/трейсы, alert `MANUAL_REVIEW` в `infrastructure/config/grafana/dashboards/{api-orchestrator,event-service,events-collector,device-collector,device-service,failed-events-processor,router-manager}.json`, `infrastructure/config/alloy/config.alloy` (FR-011).
- [X] T020 [P] Написать воспроизводимую проверку управляемого отказа и runbook для зависшей операции в `infrastructure/scripts/orchestration-quick-check.sh`, `README.md`; оформить Converged в `specs/004-events-and-orchestration/tasks.md` только по реальному результату (FR-008, FR-010, FR-011, FR-012).
- [X] T021 Опубликовать новые версии `avros/`, `protos/`, `services/device-service-client/`, `services/event-service-client/` в Nexus. Публикация отдельно от Compose smoke, без перезаписи версий (FR-002, FR-005, FR-010).
- [X] T022 Приложить безопасные снимки к `docs/screenshots/` (FR-011, FR-012).

**Проверки реализации:** `make check`, `make orchestration-quick-check` и проверка по [матрице восстановления](recovery.md). US1 и серверная часть US2 тестируются отдельно; композиция US2 требует US1, US3 требует US1 и публикацию события из US2. R1–R5 должны быть подтверждены до зависящей реализации.

## Результат converge

Выполнен 2026-12-22 07:23 UTC на ветке `seventh-module` (HEAD `5aaa8972752b3e0fcf51c28a826495a285f70dfc`, без коммита и публикации) на Proxmox VM 101 `java-lab` после Memtest86 (5 проходов, 0 ошибок). Из-за обнаруженных ранее битовых повреждений образов на диске ВМ для прогонов собраны проверенные локальные образы `iot-m7-keycloak-verified:26.0.8` (официальный Keycloak 26.0.8 + чистый Temurin JDK 21.0.10+7) и `iot-m7-clickhouse-verified:26.2.19.43` (официальный бинарник); в репозиторий изменения образов/тестовых путей не вносились.

**Проверки:**
- Java (Gradle 9.2.1, JDK 25): `:services:api-orchestrator:check` — unit 66, IT 64, покрытие строк 91,3 %; `:services:event-service:check` — unit 1, IT 15, 87,0 %; `:services:device-service:check` — unit 112, IT 54, 95,8 %; `:services:device-collector-service:check` — unit 158, IT 38, 96,6 %; провалов и ошибок 0.
- Go: `make rm-generate` из `protos-1.2.0.jar`, `make rm-test`, `make rm-it` — зелёные; интеграционный прогон включает `internal/adapter/out/postgres`, `.../redis`, `it`, в том числе `FindCommandByRequestId`, `CancelCommand`, гонки Poll/Watch/Cancel.
- Стенд `iot-smoke-m720`: `make check ENV_FILE=.env.example` — OK; `make orchestration-quick-check` — `happy-path` PASS; `event-read` PASS (включая 429 + `Retry-After` и снятие паузы); `event-rejected` PASS (`ROLLED_BACK` после logout, штатный `event-service` возвращён); ручной сценарий: pause `device-collector-service` → 202, `ACCEPTED`/`RUNNING` → `MANUAL_REVIEW` (`DEADLINE_EXCEEDED`) → `ResolveAgentReview` → `RESOLVED_MANUALLY` → unpause → следующее обновление того же устройства `SUCCEEDED`.
- Матрица восстановления AC-01…AC-08 и R10-01…R10-10 сверена с тестами; добавлены проверки ABA-возврата версии, восстановления `null`, повтора `RESTORE`, сохранения `oldVersion`/`routerId` после `APPLIED` и обновления сервисного JWT после TTL (`ServiceTokenClientTest`). Аудит покрытия выполнен отдельным исполнителем; его замечания перепроверены по коду и тестам, подтверждённые пробелы закрыты тестами.

**Статус: Converged** по FR-001…FR-012 (реализация и проверки на ветке). T021 выполнена 2026-12-22: в Nexus стенда опубликованы `avros 1.6.0`, `protos 1.2.0`, `device-service-client 1.1.0`, `event-service-client 1.0.0`; тег `avros/v1.6.0` создан и отправлен, коммит `f1fb2a4` отправлен в `seventh-module`. `make avros-check` и `make protos-check` требуют поднятого Nexus с предыдущими релизами и на одноразовом стенде не перезапускались.
