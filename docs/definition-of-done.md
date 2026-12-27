# Definition of Done — IoT Platform

Критерии приёмки по частям платформы. Отметка ставится, когда пункт подтверждён указанной проверкой.
Пути — от корня репозитория. `dc` = `docker compose -f infrastructure/docker-compose.yaml`,
`svc` = `./gradlew :services:events-collector-service`.

Каждая новая часть добавляет свою секцию. Если она меняет требования к уже сделанному, пункты прежней секции
правятся на месте (прежние формулировки — в истории Git), а в новой секции есть перечень этих изменений.

- [Приём событий (events-collector-service)](#приём-событий-events-collector-service)
- [Реестр устройств (device-collector-service, avros)](#реестр-устройств-device-collector-service-avros)
- [Управление устройствами (device-service)](#управление-устройствами-device-service)
- [Обработка ошибок и архив (failed-events-processor, MinIO)](#обработка-ошибок-и-архив-failed-events-processor-minio)
- [Управление роутерами (router-manager)](#управление-роутерами-router-manager)
- [События и API-оркестратор](#события-и-api-оркестратор)

---

# Приём событий (events-collector-service)

## Контракты и Kafka

- [ ] Схемы `DeviceEvent`, `DeviceInfo` и `FailedEvent` — в проекте `avros/` (см. «Реестр устройств», раздел avros); поля и типы — как
  в задании, namespace — `com.github.gluhov.iotplatform.events.avro`. Локальных `.avsc` в сервисе нет.
- [ ] Входная тема `events`, выходная `devices` (`.env.example`: `KAFKA_EVENTS_TOPIC`, `KAFKA_DEVICES_TOPIC`).
- [ ] Ключ обеих тем - `deviceId`: `DeviceEvent` отправляется с ключом `deviceId` (`check-local.sh`, `ItEventsCollectorTest`),
        `DeviceInfo` - `KafkaDeviceInfoProducer` (`KafkaDeviceInfoProducerTest.givenDevice_whenPublish_thenSendKeyedByDeviceId`).
- [ ] `events` - `cleanup.policy=delete`, `devices` - `cleanup.policy=delete` и `retention.ms` = `KAFKA_DEVICES_RETENTION_MS`
        (ADR-0011: сжатие стирало порядок «команда -> снимок»; `kafka-init` выставляет их при каждом запуске),
        `failed-events` - `cleanup.policy=delete`, `retention.ms` = `KAFKA_FAILED_EVENTS_RETENTION_MS` (14 суток), 3 раздела: `make topics`.
- [ ] Темы создаются автоматически: контейнер `kafka-init` -> `infrastructure/init/kafka/init-topics.sh`,
        `make health` - у `kafka-init` exited, код 0.

## Прием событий

- [ ] Listener читает по одному сообщению: `max-poll-records: 1`, `listener.type: single`, `batch = "false"`
  (`application.yaml`, `KafkaEventListener`).
- [ ] `enable-auto-commit: false`, `ack-mode: manual_immediate` (`application.yaml`).
- [ ] Offset подтверждается только после записи в обе таблицы: `EventIngestionScenarioTest`
  (`givenValidEvent_whenOnEvent_thenStoreAndAcknowledge` - порядок insert -> insert -> ack;
  `givenEventInsertFailure_whenOnEvent_thenNoAck`, `givenOutboxInsertFailure_whenOnEvent_thenNoAck` - ack не вызван).
- [ ] Невалидные `eventId`/`deviceId`/`timestampMs` - ack не вызван, записи нет (`EventIngestionScenarioTest`,
  `givenBlank*`/`givenInvalidTimestamp*`).
- [ ] Ни одно сообщение не пропускается молча: временный сбой Schema Registry повторяется, недесериализуемые и
   невалидные сообщения публикуются в `failed-events` (`FailedEvent` с исходными байтами); сообщение, не записанное в
   ClickHouse за `EVENTS_MAX_ATTEMPTS` попыток, — тоже в `failed-events`; offset подтверждается только после ответа брокера
   на публикацию, а если публикация не удалась — не подтверждается (`KafkaConfig`, `KafkaErrorClassifier`,
   `FailedEventRecoverer`); committed offset после ошибки и следующего корректного сообщения -
   `ItKafkaErrorHandlingTest`.
- [ ] Redis не участвует в приеме: `EventIngestionService` не зависит от Redis-портов.
- [ ] Успешный прием создает строку в `device_events` и начальную строку `device_outbox`
  (`ItEventsCollectorTest.givenEvent_whenIngest_thenStoredWithInitialOutbox`, `check-local.sh` шаги 3-4).

## Outbox

- [ ] `device_outbox` - `ReplacingMergeTree(state_version)` (`infrastructure/init/clickhouse/01-schema.sh`)
- [ ] Смена статуса - вставка новой версии; `ALTER TABLE ... UPDATE` отсутствует:
    `grep -rni "alter table" services/` - пусто.
- [ ] Выборка через `FINAL` (`ClickHouseOutboxRepository.SELECT_PENDING`).
- [ ] Повторная попытка увеличивает `attempts`
  (`OutboxPublishingServiceTest.givenKafkaFailure_whenPublishBatch_thenFailedVersionWithIncrementedAttempts`,
   `ItEventsCollectorTest.givenPublishFailure_whenRetry_thenSentOrStopsAfterMaxAttempts`).
- [ ] После `OUTBOX_MAX_ATTEMPTS` запись не выбирается (`ItEventsCollectorTest.givenPublishFailure_whenRetry_thenSentOrStopsAfterMaxAttempts`).
- [ ] Повторная доставка не откатывает SENT (`ItEventsCollectorTest.givenRedeliveredEvent_whenIngest_thenDuplicateCollapsesAndSentKept`).

## Redis

- [ ] Redis работает через Sentinel (ADR-0008): адрес основного узла клиенты получают у Sentinel (`REDIS_SENTINEL_MASTER`,
  `REDIS_SENTINEL_NODES`, профиль `docker` в `application-docker.yaml`); `make redis-cli` подключается к текущему master.
- [ ] Аренда `outbox:lease` со случайным токеном, `SET NX PX` (`RedisLeaseService`,
   `ItRedisLeaseServiceTest.givenHeldLease_whenAcquireAgain_thenFails`).
- [ ] Освобождение только при совпадении токена - Lua-скрипт (`RedisLeaseServiceTest.givenOwnerToken_whenRelease_thenKeyDeleted`,
   `givenForeignToken_whenRelease_thenKeyKept`; на настоящем Redis - `ItRedisLeaseServiceTest.givenOwnerToken_whenRelease_thenKeyDeleted`,
   `givenStaleToken_whenRelease_thenForeignLeaseKept`).
- [ ] Учет устройств в `devices:published` и отпечатков опубликованных данных в `devices:fingerprint`
   (`RedisPublishedDeviceStore`); в `devices` уходит сообщение, только если устройство новое или отпечаток изменился.
- [ ] `SADD`, время снимка и отпечаток — только после успешной отправки (`OutboxPublishingServiceTest.givenNewDevice_whenPublishBatch_thenPublishMarkAndSent`) -
   `givenKafkaFailure_whenPublishBatch_thenFailedVersionWithIncrementedAttempts` - `markPublication` не вызван).
- [ ] Отметки публикации пишутся одним Lua-скриптом с проверкой `ownerToken` и защитой от отката времени снимка
   (`RedisPublishedDeviceStore.markPublication`); на настоящем Redis - `ItRedisPublishedDeviceStoreTest` (чужая или истёкшая
   аренда - ничего не записано; более старый снимок - время и отпечаток не откатываются); потеря аренды во время отправки -
   `ItEventsCollectorTest.givenLeaseLostDuringSend_whenPublish_thenRedisKeepsNewOwnerStateAndNoSentVersion`,
   `OutboxPublishingServiceTest.givenLeaseLostDuringSend_whenPublishBatch_thenNoMarksAndNoOutboxVersion`.
- [ ] Без аренды публикации нет (`OutboxPublishingServiceTest.givenLeaseNotAcquired_whenPublishBatch_thenNothingPublished`).
- [ ] Аренда проверяется и продлевается после выборки - перед каждой записью, в том числе первой, и перед каждой
   записью версии outbox (`OutboxPublishingServiceTest.givenSeveralRecords_whenPublishBatch_thenLeaseExtendedBeforeEachRecordAndWrite`).
- [ ] Владение сохраняется на время блокирующих вызовов - фоновое продление каждые TTL/3
   (`LeaseGuardTest.givenHeldLease_whenTimePasses_thenHeartbeatExtends`; на настоящем Redis -
   `ItRedisLeaseServiceTest.givenLeaseGuard_whenLongerThanTtl_thenLeaseKept`).
- [ ] При потере аренды обработка останавливается, новая версия outbox и аудит не пишутся
   (`OutboxPublishingServiceTest.givenLeaseLostDuringSelection_whenPublishBatch_thenNothingPublished`,
   `givenLeaseLostMidBatch_whenPublishBatch_thenBatchStops`, `givenLeaseLostDuringSend_whenPublishBatch_thenNoOutboxVersion`,
   `givenLeaseLostAfterKafkaFailure_whenPublishBatch_thenNoFailedVersion`, `givenRedisFailureOnExtend_whenPublishBatch_thenBatchStops`;
   `LeaseGuardTest.givenForeignLease_whenHeartbeat_thenLostAndNoMoreExtends`;
   на настоящем Redis - `ItRedisLeaseServiceTest.givenForeignLease_whenGuardHeartbeat_thenLost`).
- [ ] TTL истёк во время `findPending`, аренду взял другой экземпляр - ничего не отправлено и не записано, аренда
   нового владельца не тронута (`ItEventsCollectorTest.givenLeaseExpiredDuringSelection_whenPublish_thenNothingPublishedOrWritten`).

## Масштабирование

- [ ] Несколько реплик в одной consumer group: `dc up -d --scale events-collector-service=2 events-collector-service`,
   `kafka-consumer-groups.sh --describe --group events-collector` - разделы распределены между репликами.
- [ ] Публикатор single-active: в каждый момент аренду `outbox:lease` держит один экземпляр (аренда - на одну
   итерацию, раздел 11.1); при двух репликах каждая outbox-запись опубликована один раз: число `PUBLISHED`
   в логах равно числу событий, в `devices` нет дублей.

## Наблюдаемость

- [ ] `/actuator/health` и `/actuator/prometheus` отвечают (`check-local.sh` шаг 8, `curl localhost:<порт>/actuator/prometheus`, порт - `make urls`).
- [ ] Прикладные метрики с требуемыми именами (`MetricsFacadeTest.givenAllMetricsUpdated_whenScrape_thenRequiredPrometheusNames`).
   `outbox_candidate_created_total` - в Mimir после relabel (в `/actuator/prometheus` - `outbox_candidate_total`,
   ограничение Prometheus Java client 1.x, см. README, раздел 16).
- [ ] Логи - JSON с `traceId`, `eventId`, `deviceId`, `topic`, `partition`, `offset` (`dc logs events-collector-service`).
- [ ] Ошибка обработки outbox-записи пишется внутри MDC и трейса события: в «Outbox record not processed» есть
   `eventId`, `deviceId`, `traceId` приема, `status=ERROR`, `errorClass`, `errorMessage`; аудит `ERROR` - в том же контексте
   (`OutboxPublishingServiceTest.givenRedisFailure_whenPublishBatch_thenErrorLoggedAndAuditedInsideEventScope`;
   с настоящей трассировкой - `ItEventsCollectorTest.givenRedisFailure_whenPublish_thenErrorLogLinkedToEventAndIngestionTrace`).
- [ ] Трассировка успешного пути в Tempo - один сквозной трейс: прием (`events process`) и публикация (`outbox publish`,
   дочерний спан) - `docs/screenshots/tempo-trace-end-to-end.png`; контекст переносится через `trace_id`/`span_id`
   в `device_outbox` (`ItEventsCollectorTest.givenNewDevice_whenPublish_thenDeviceInfoSentAndSecondEventSkipped`).
- [ ] Трассировка пути пропуска публикации - в трейсе своего события (`outbox publish` -> `redis devices:published check`
   -> `redis outbox:lease extend` -> `append SENT version`, без `devices send`) - `docs/screenshots/tempo-trace-skip.png`.
- [ ] Дашборд Grafana "IoT Platform - events-collector-service" - `docs/screenshots/grafana-events-collector.png`.

## Тесты

- [ ] Модульные тесты: `svc:test` (`make test`) - зеленые.
- [ ] Интеграционные тесты на Testcontainers: `svc:integrationTest` (`make integration-test`) - зеленые без запущенного стенда.
- [ ] Покрытие строк >= 70%: `svc:check` (`make coverage`, правило `jacocoTestCoverageVerification`), Avro-классы исключены.

## Репозиторий и документация

- [ ] README со всеми разделами задания и таблицей типовых проблем.
- [ ] Диаграммы приёма событий в Mermaid: `component-events-collector.mmd`, `sequence-ingest.mmd`,
   `sequence-outbox-publish.mmd`.
- [ ] `infrastructure/docker-compose.yaml` без поля `version`; healthcheck у kafka, schema-registry, clickhouse, redis,
   events-collector-service; зависимости через `condition: service_healthy` / `service_completed_successfully`.
- [ ] `init-topics.sh`, скрипт схемы ClickHouse (`01-schema.sh`), `.env.example` на месте.
- [ ] Нет секретов в Git: `git ls-files | grep -x .env` - пусто.
- [ ] Нет образов `latest`: `grep -rn ':latest' infrastructure services .env.example` - пусто.
- [ ] Быстрая проверка `services/events-collector-service/scripts/check-local.sh` -> "All checks passed" - напрямую
   из любого каталога, через `make check-local` и `./gradlew :services:events-collector-service:checkLocal`;
   корневой `.env` передается Compose через `--env-file`, симлинк `infrastructure/.env` не нужен.

---

# Реестр устройств (device-collector-service, avros)

device-collector-service, проект avros и изменения в приёме событий. Дополнительная часть задания
(Patroni, PITR, учения) сюда не входит.

## Дизайн

- [ ] Все диаграммы в Mermaid, в `diagrams/`; файлов PlantUML в репозитории нет (`git ls-files '*.puml'` — пусто).
- [ ] Обновлены: контекстная `context.mmd`, контейнерная `containers.mmd`, диаграммы events-collector-service,
  которые затрагивают изменения: `component-events-collector.mmd`, `sequence-ingest.mmd`, `sequence-outbox-publish.mmd`.
- [ ] Созданы для device-collector-service: компонентная `component-device-collector.mmd` и последовательности
  `dcs-success-sequence.mmd`, `dcs-duplicate-sequence.mmd`, `dcs-error-sequence.mmd`.
- [ ] Для failed-events-processor: компонентная `component-failed-events-processor.mmd` и последовательность
  `fep-error-to-minio-sequence.mmd`; в остальных диаграммах нет DLT: `grep -rIn -i dlt diagrams` — пусто.
- [ ] Дизайн и этот DoD приняты преподавателем до начала работы над кодом.

## Проект avros

- [ ] `avros/` — отдельный проект монорепозитория со своими `build.gradle.kts` и `Dockerfile`.
- [ ] Все Avro-схемы платформы лежат только в `avros/`: `git ls-files '*.avsc'` выводит только пути `avros/…`;
  в events-collector-service локальных `.avsc` нет.
- [ ] Сборка генерирует Java-классы и публикует версионированный артефакт в Nexus (задача compose `avros-publish`,
  `avros/scripts/container-publish.sh`, `make avros-up`). Выпущенная версия не перезаписывается: публикация той же
  версии с другими схемами завершается ошибкой, с теми же схемами - ничего не меняет (код 0).
- [ ] Совместимость проверяется до публикации в Nexus и при регистрации. До загрузки артефакта `avros-publish` сверяет
  схемы в режиме FULL и с последней выпущенной версией в Nexus (`checkAvrosCompatibility`), и со **всеми** версиями,
  зарегистрированными в Schema Registry (`checkRegisteredSchemas`); обе проверки - зависимости `PublishToMavenRepository`,
  прямой `./gradlew :avros:publish` их не обходит (`make avros-check` - без публикации). Нет параметров Schema Registry,
  она недоступна или схема несовместима - ошибка до загрузки, в Nexus ничего не попало (проверено: несовместимая схема в
  Schema Registry при чистой истории Nexus, остановленная Schema Registry, прямой `:avros:publish` без параметров; до
  правки такая версия попадала в `maven-releases`). При регистрации `schema-register`
  (`avros/scripts/container-register.sh`) субъектам задаётся режим `FULL_TRANSITIVE`, и Schema Registry проверяет схему
  на совместимость со **всеми** зарегистрированными версиями. Несовместимое изменение (например, новое поле без
  значения по умолчанию) останавливает конвейер с кодом ≠ 0.
- [ ] После публикации в Nexus конвейер регистрирует схемы в Schema Registry; у субъектов `events-value`,
  `devices-value`, `failed-events-value` режим `FULL_TRANSITIVE`
  (`curl localhost:8081/config/<субъект>`); повторный запуск `make schemas-register` ничего не меняет.
- [ ] Все четыре сервиса (events-collector-service, device-collector-service, device-service, failed-events-processor) подключают avros из Nexus с явной версией (`avrosVersion = "1.4.0"`): в `build.gradle.kts` нет
  `+`, `latest`, диапазонов.
- [ ] Продюсеры не регистрируют схемы сами: `auto.register.schemas=false`. Отправка с незарегистрированной
  схемой завершается ошибкой, а не новой версией в Schema Registry.

## Изменения в приёме событий

Пункты секции «Приём событий» выше исправляются вместе с кодом (задача T074, P8): avros, обработка ошибок (`failed-events`), отпечаток.


- [ ] `DeviceEvent` расширен блоком данных устройства: минимум имя, операционная система и её версия, версия
  прошивки. Существующие поля не удалены и не переименованы; новые поля необязательные, со значением по умолчанию.
- [ ] `DeviceInfo` несёт те же данные устройства.
- [ ] Совместимость доказана тестом: сообщение предыдущей версии читается новой схемой и наоборот
  (`ContractCompatibilityTest` в обоих сервисах).
- [ ] В таблицу событий ClickHouse новые колонки добавлены обратно совместимой миграцией
  (`infrastructure/init/clickhouse/03-device-snapshot.sh`, `04-device-profile.sh`: `ADD COLUMN IF NOT EXISTS`,
  значения по умолчанию); задача `clickhouse-init` выполняет их при каждом запуске стенда, поэтому повторный запуск на
  существующем томе проходит без ошибок (`make up` -> `clickhouse-init` `Exited (0)`), старые строки читаются.
- [ ] Дедупликация по набору полей устройства. Отпечаток — SHA-256 данных устройства без полей, меняющихся
  с телеметрией (`lastSeenAtMs`, показания сенсоров); состав полей описан в дизайне. В `devices` уходит сообщение,
  только если устройство новое или отпечаток изменился. Новый отпечаток сохраняется в Redis только после
  подтверждения Kafka. Проверки:
  - unit (`DeviceFingerprintTest`, `OutboxPublishingServiceTest`): те же данные — публикации нет; изменились имя, ОС
    или прошивка — `UPDATED`; новое устройство — `CREATED`; сбой отправки — отпечаток не изменился, следующая попытка
    публикует;
  - стенд: два события с одинаковыми данными устройства дают одно сообщение в `devices` (`check-local.sh`, шаг 10:
    исход аудита `SKIPPED`); отпечатки - Redis-хеш `devices:fingerprint`.
- [ ] Тема `failed-events` создаётся автоматически (`init-topics.sh`, `KAFKA_FAILED_EVENTS_TOPIC`); прежние `events-dlt` и `devices-dlt` удаляются там же.
- [ ] Невалидное сообщение сразу уходит в `failed-events`. Сообщение, не записанное в ClickHouse за заданное число
  попыток, уходит в `failed-events`, после чего смещение подтверждается после ответа брокера (lag группы — 0); публикация
  недоступна — смещение не подтверждается. Повторов без ограничения нет (кроме недоступного Schema Registry - сбой
  инфраструктуры, а не сообщения). Тесты: `KafkaConfigTest`, `FailedEventRecovererTest`,
  `ItKafkaErrorHandlingTest.givenStorageFailure_whenConsume_thenRetriedMaxAttemptsThenFailedEvent`,
  `givenInvalidEvent_whenConsume_thenFailedEventAndOffsetCommitted`.
- [ ] Число попыток, паузы и их рост, тайм-ауты и размеры пулов задаются переменными окружения и перечислены
  в `.env.example`: `EVENTS_MAX_ATTEMPTS`, `EVENTS_RETRY_INTERVAL`, `EVENTS_RETRY_MULTIPLIER`, `CLICKHOUSE_POOL_SIZE`,
  `CLICKHOUSE_CONNECTION_TIMEOUT_MS`, `REDIS_TIMEOUT`, `KAFKA_SEND_TIMEOUT`, `KAFKA_PRODUCER_MAX_BLOCK_MS`,
  `KAFKA_PRODUCER_REQUEST_TIMEOUT_MS`, `KAFKA_PRODUCER_DELIVERY_TIMEOUT_MS`, `OUTBOX_*`. Фиксированы только значения,
  определяющие поведение (`max-poll-records: 1`, ручной ack, `acks: all`).

## device-collector-service

- [ ] Читает `devices` по одному сообщению (`max-poll-records: 1`, `enable-auto-commit: false`, `ack-mode:
  manual_immediate` в `application.yaml`); смещение подтверждается только после `COMMIT` в PostgreSQL
  (`DeviceInfoListenerTest`, `DeviceRegistryServiceTest`).
- [ ] Работает только с ShardingSphere-Proxy: один datasource — логическая база `devices` (`DEVICES_DB_URL` ->
  `shardingsphere-proxy:3307`); адресов шардов в конфигурации сервиса нет (`grep -rn "postgres-shard"
  services/device-collector-service/src/main` — пусто).
- [ ] Идемпотентность: повторное сообщение не меняет запись (`seen_count` не растёт); более старое сообщение
  не перезаписывает более новое. Подтверждается IT: `ItDeviceCollectorTest.givenSameMessageTwice_whenConsumed_thenSeenCountOne`,
  `givenOlderEventAfterNewer_whenConsumed_thenStale`.
- [ ] Невалидные сообщения сразу уходят в `failed-events`; сообщения, не записанные за заданное число попыток
  (`DEVICES_MAX_ATTEMPTS`), — в `failed-events`; обработка следующих сообщений продолжается, а если публикация не
  удалась — смещение не подтверждается
  (`ItDeviceCollectorTest.givenInvalidMessage_whenConsumed_thenPublishedAndNextProcessed`,
  `givenUndeserializableMessage_whenConsumed_thenPublishedAsIs`; `KafkaConfigTest`, `FailedEventRecovererTest`).
- [ ] Все параметры, включая тайм-ауты (подключение, запрос, блокировка), число попыток, паузы и их рост,
  задаются переменными окружения и перечислены в `.env.example`: `DEVICES_MAX_ATTEMPTS`, `DEVICES_RETRY_INTERVAL`,
  `DEVICES_RETRY_MULTIPLIER`, `DEVICES_MAX_FUTURE_SKEW`, `DEVICES_SHARD_CACHE_TTL`, `DEVICES_DB_POOL_SIZE`,
  `DEVICES_DB_CONNECTION_TIMEOUT_MS`, `FAILED_EVENTS_PUBLISH_TIMEOUT`, `FAILED_EVENTS_MAX_BLOCK_MS`,
  `FAILED_EVENTS_REQUEST_TIMEOUT_MS`, `FAILED_EVENTS_DELIVERY_TIMEOUT_MS`; тайм-ауты запросов, блокировок и соединения с шардами - на стороне Proxy
  (`SHARD_STATEMENT_TIMEOUT_MS`, `SHARD_LOCK_TIMEOUT_MS`, `SHARD_CONNECTION_TIMEOUT_MS`, шаблон `database-devices.yaml`),
  `connectTimeout`/`socketTimeout` - `DEVICES_DB_CONNECT_TIMEOUT_S`, `DEVICES_DB_SOCKET_TIMEOUT_S` (в `DEVICES_DB_URL`). Фиксированы только значения,
  определяющие поведение (`max-poll-records: 1`, ручной ack, `acks: all`).
- [ ] Миграций в сервисе нет: в `services/device-collector-service` нет Flyway и DDL
  (`grep -rniE "flyway|create table|alter table" services/device-collector-service/src/main` — пусто).

## База данных

- [ ] Два шарда PostgreSQL 18 (`postgres-shard-0`, `postgres-shard-1`); стратегия по хешу, ключ `device_id`; запрос по
  `device_id` уходит на один шард (`make shard-of ID=<deviceId>` — `PREVIEW` в Proxy; журнал Proxy: `Actual SQL: shard_N`).
- [ ] ShardingSphere-Proxy — отдельный контейнер. Конфигурация лежит в репозитории
  (`infrastructure/config/shardingsphere/global.yaml`, `database-devices.yaml`), пароли подставляются из переменных
  окружения скриптом `render-config.sh`: в репозитории только шаблоны, поиск паролей по `git grep` ничего не находит.
- [ ] У каждого шарда есть реплика только для чтения с потоковой репликацией (`postgres-shard-N-replica`; роль
  `replicator`, слот `replica_N`; `infrastructure/init/shards/`, `config/postgres/pg_hba.conf`). `make replication-status`
  завершается кодом 0 и проверяет:
  - на primary `pg_stat_replication` показывает реплику в состоянии `streaming`, слот `replica_N` активен;
  - на реплике `pg_is_in_recovery()` = `true`, `SHOW transaction_read_only` = `on`, запись отклоняется;
  - строка, записанная через Proxy, появляется на реплике своего шарда (число строк `devices` на шарде и его реплике
    совпадает).
- [ ] Чтение карточки устройства (device-service) идёт с реплик: логическая база `devices_read` в Proxy
  (`infrastructure/config/shardingsphere/database-devices_read.yaml`) указывает только на реплики шардов; запись — только
  на primary через базу `devices` (`database-devices.yaml`). Проверка: `make ds-quick-check` (данные видны в реплике за 5 с)
  и `make replication-status`.
- [ ] Для каждого шарда есть резервная копия: `make shard-backup` (`infrastructure/config/postgres/shard-backup.sh`)
  создаёт отдельную копию на шард (`shard_0.dump`, `shard_1.dump`) в `backups/<время>/` с `manifest.txt` (число строк,
  версия схемы, SHA-256, позиции группы `device-collector` по каждому разделу); копия снимается с реплики, сервисы не останавливаются.
  Восстановление - `make shard-restore CONFIRM=yes` (удаляет данные шардов; без `CONFIRM=yes` отказ); после него
  позиции группы по всем разделам равны записанным в manifest (раздел без коммитов к моменту копии - сброшен
  к началу), устройства из manifest читаются через Proxy, реплики снова `streaming`. Копии по расписанию в MinIO (`backups/postgres/`) делает
  `backup-runner` тем же `shard-backup.sh`, восстановление из них — `make shard-restore FROM=minio BACKUP=<метка> CONFIRM=yes`
  (раздел «Обработка ошибок и архив»).
- [ ] Миграции выполняет только `db-migrator` на Flyway (`services/db-migrator`, `db/migration/devices`). Миграции
  обратно совместимы и написаны с `IF NOT EXISTS`. Мигратор применяет схему напрямую к primary каждого шарда по очереди
  (не через Proxy) и затем сверяет версии; способ описан в дизайне и в README, раздел 20.2. Повторный запуск применяет 0
  миграций (`applied 0 migration(s)`); расхождение версий даёт код завершения ≠ 0 (`DbMigrator`: `schema versions differ between shards`).

## Запуск

- [ ] Порядок старта в Docker Compose: Nexus, Kafka и Schema Registry → сверка схем и публикация avros → регистрация схем → `db-migrator` →
  `shardingsphere-proxy` → сервисы. Redis (`redis` → `redis-replica` → `redis-sentinel-1..3`) и Keycloak (realm `iot-platform`
  импортируется из репозитория) от шардов не зависят и входят в базовый стенд; `postgres` (база `iot_commands` router-manager) тоже входит в базовый стенд, без профиля `platform`; `device-service` ждёт `keycloak`, `redis`,
  `redis-sentinel-1..3`, `shardingsphere-proxy` в состоянии `service_healthy`. Каждый шаг ждёт успешного завершения предыдущего (`service_completed_successfully` или
  `service_healthy`), а не запуска контейнера. Проверки:
  - `make up` на чистом стенде (после `make clean`) завершается успешно; одноразовые задачи — `Exited (0)`;
  - если регистрация схем завершилась ошибкой, `db-migrator` и сервисы не стартуют;
  - цепочка в `docker-compose.yaml`: `nexus` -> `nexus-init`, `schema-registry` -> `avros-publish` -> `schema-register` -> `db-migrator` ->
    `shardingsphere-proxy` -> `device-collector-service` (`docker compose config` показывает `depends_on`);
    `events-collector-service` ждёт `schema-register`, `kafka-init`, `clickhouse-init`; `device-service` ×2 ждёт `schema-register`,
    `kafka-init` (завершены) и `keycloak`, `redis`, `redis-sentinel-1..3`, `shardingsphere-proxy` (`service_healthy`);
    `minio` -> `minio-init`; `failed-events-processor` ждёт `schema-register`, `kafka-init`, `minio-init` (завершены) и
    `schema-registry`, `minio` (`service_healthy`); `backup-runner` ждёт `clickhouse-init`, `minio-init`, `kafka-init` и обе
    реплики шардов. MinIO входит в базовый стенд, а не в профиль `platform`.
- [ ] У всех образов явный тег, не `latest`.
- [ ] Секретов в репозитории нет; `.env.example` содержит все переменные с безопасными значениями-заглушками.

## Наблюдаемость

- [ ] Метрики со всех компонентов: оба сервиса и device-service (`/actuator/prometheus`, jobs `events-collector-service`,
  `device-collector-service`, `device-service` — management-порт 8081 внутри сети Compose, на хост не публикуется);
  их собирает Alloy (все экземпляры, DNS Docker) и передаёт в Mimir по remote write (Prometheus заменён Mimir, ADR-0016), состояние сбора — в интерфейсе Alloy (ADR-0012), `up` каждого экземпляра равен 1; ShardingSphere-Proxy (агент метрик из образа 5.5.3, `PROXY_AGENT_ENABLED=true`, job
  `shardingsphere-proxy`), шарды PostgreSQL и их реплики (`postgres-exporter` v0.20.1 на каждый, job `postgres-shards`;
  отставание реплики - `pg_replication_lag_seconds`, `pg_stat_replication_pg_wal_lsn_diff`), Kafka (job `kafka`).
  Все цели профиля `observability`, которые опрашивает Alloy, — `up` (`make obs-check`); платформенный экспортёр `postgres`
  относится к профилю `platform`, MinIO и failed-events-processor (job `failed-events-processor`) входят в базовый стенд; цели `router-manager` (базовый стенд) и `router-emulator` (профиль `emulator`) тоже должны быть `up` (раздел router-manager).
- [ ] Дашборды в Grafana: «events-collector-service», «device-collector-service», «device-service» (`device-service.json`), «failed-events-processor», «MinIO», «Proxy и шарды реестра устройств»
  (`device-shards`), «Kafka» — панели получают данные (все запросы дашбордов возвращают ряды при нагрузке).
- [ ] Логи всех компонентов в Loki: по каждому контейнеру стенда находятся строки (`{container="iot-…"}`); в логах
  device-collector-service есть метка `shard`.
- [ ] Один traceId проходит от события в `events` до записи в PostgreSQL через оба сервиса: в Tempo одна трасса
  со спанами events-collector-service (приём, публикация outbox, `devices send`) и device-collector-service
  (`devices process`, `transaction`, `insert devices`) - `docs/screenshots/tempo-trace-events-to-postgres.png`.
- [ ] Один traceId проходит от события в `events` до объекта ошибки в MinIO: в Tempo одна трасса со спанами `events process`,
  `validate`, `failed-events send` (events-collector-service), `failed-events process` и `s3.put-object` (failed-events-processor);
  `traceId` равен полю объекта - `docs/screenshots/tempo-trace-failed-events.png`.

## Тесты реестра устройств и avros

- [ ] Unit-тесты логики сервисов (`make test`, `make dcs-test`, `make ds-test`; числа — из отчётов сборки
  `build/test-results/test`: events-collector-service — 148, device-collector-service — 157, failed-events-processor — 48, device-service — 100;
  db-migrator — числа нет, отчёта сборки в репозитории нет); порог покрытия JaCoCo выполняется (70 %, `make coverage`,
  `make dcs-coverage`; у device-service — `make ds-coverage`), сгенерированные Avro-классы из отчёта исключены.
- [ ] Интеграционные тесты сервисов на Testcontainers (числа — из `build/test-results/integrationTest`: events-collector-service — 38,
  `make integration-test`; device-collector-service — 29, `make dcs-it`; failed-events-processor — 8; device-service — 49, `make ds-it`).
- [ ] Быстрая проверка `services/device-collector-service/scripts/quick-check.sh` -> "All checks passed" - напрямую,
  через `make dcs-quick-check` и `./gradlew :services:device-collector-service:quickCheck`: ждёт сохранения устройства,
  подтверждает его на ожидаемом шарде (напрямую в PostgreSQL) и отсутствие на другом.
- [ ] Шардирование: поднимаются два контейнера PostgreSQL и ShardingSphere-Proxy. После сохранения через Proxy
  тест проверяет напрямую в шардах, что запись есть на ожидаемом шарде и её нет на другом
  (`ItDeviceCollectorTest.givenDeviceInfo_whenConsumed_thenStoredOnItsShard`,
  `givenManyDevices_whenConsumed_thenSpreadOverShards`).
- [ ] Тесты публикации в `failed-events` для обоих сервисов: невалидное сообщение, исчерпание попыток, публикация не удалась
  (events-collector-service — `ItKafkaErrorHandlingTest`, `KafkaConfigTest`, `FailedEventRecovererTest`; device-collector-service —
  `ItDeviceCollectorTest`, `KafkaConfigTest`, `FailedEventRecovererTest`); путь до объекта в MinIO — `ItFailedEventToObjectTest`
  в обоих сервисах.
- [ ] `./gradlew check` проходит.

## Что сдаётся

- [ ] Ссылка на репозиторий.
- [ ] Диаграммы и этот Definition of Done.
- [ ] Снимки экрана Grafana в `docs/screenshots/`: панели с метриками (оба сервиса, Proxy, шарды, Kafka) —
  `grafana-events-collector.png` (events-collector-service), `grafana-device-collector.png`, `grafana-proxy-shards.png`,
  `grafana-kafka.png` — и одна сквозная трасса `tempo-trace-events-to-postgres.png` (события -> PostgreSQL через оба
  сервиса).
- [ ] README: порядок запуска (раздел 10) и способ проверить, на какой шард попал `deviceId` (раздел 21).

---

# Управление устройствами (device-service)

Порядок запуска и проверки API — в [README, раздел 22](../README.md).

Что эта часть меняет в уже сделанном (пункты секций выше правятся на месте вместе с кодом, задача T070):

- avros 1.3.0: в `DeviceInfo` поле `operation`; все три сервиса подключают `avrosVersion = "1.3.0"` («Проект avros»).
- Приём событий: Redis через Sentinel (`REDIS_SENTINEL_MASTER`, `REDIS_SENTINEL_NODES`) вместо прямого адреса («Redis»).
- Реестр устройств: команды `CREATE`/`UPDATE`/`DELETE`, исход `IGNORED`, колонки `version`, `managed_at`, `deleted_by`
  (миграция V3), сброс кэша после `COMMIT`, Redis как новая зависимость («device-collector-service», «База данных»).
- Тема `devices`: `cleanup.policy=delete` и `retention.ms` вместо сжатия (ADR-0011); предупреждение `shard-restore.sh`
  о копии старше срока хранения («База данных», бэкап).
- Кэш устройства: порог версии в отдельном ключе `device:floor:v1:{deviceId}` со сроком `DEVICE_CACHE_FLOOR_TTL`
  (ADR-0003), его снимает успешное чтение («device-service», «Redis»).
- Ключи кэша: `device:cache:v1:{deviceId}` и `device:floor:v1:{deviceId}` (префиксы не являются началом друг друга,
  `deviceId` с `:` их не смешивает); прежние `device:v1:*` не читаются и истекают сами.
- `null` в `settings`, `attributes` и среди их значений — `400 VALIDATION_FAILED`, команда не публикуется.
- Предварительная проверка записи: реплика, а при её недоступности — кэш карточек; нет карточки или Redis недоступен —
  `503 READ_MODEL_UNAVAILABLE`; счётчик `device_command_precheck_cache_total`.
- Раздел, добавленный к теме `devices` у работающей группы, читается с начала без перезапуска при любом числе
  экземпляров (`DEVICES_CONSUMER_METADATA_MAX_AGE_MS`, ADR-0011); health `DOWN` при остановленном обработчике.
- Keycloak по HTTP: `"sslRequired": "none"` у realm `iot-platform` (стенд локальный); тесты задают его у `master` и своих realm.
- Запуск: Keycloak с realm из репозитория и Redis с Sentinel — в базовом стенде, а не в профиле `platform` («Запуск»).
- Наблюдаемость: job `device-service` (management-порт 8081 внутри сети Compose; на основном порту actuator не открыт),
  дашборд «IoT Platform — device-service» (`infrastructure/config/grafana/dashboards/device-service.json`), метрики
  `device_commands_*`, `device_cache_*` без `deviceId` в метках («Наблюдаемость», README раздел 16).
- Чтение: `GET` — из Redis и реплик через `devices_read` (ADR-0004; «Данные в PostgreSQL» и «База данных» — раздел 20.3).

---

# Обработка ошибок и архив (failed-events-processor, MinIO)

Порядок запуска, обработка ошибок и проверки архива — в [README, раздел 23](../README.md).

Что эта часть меняет в уже сделанном (пункты секций выше правятся на месте вместе с кодом, задача T074):

- avros 1.4.0: запись `FailedEvent`, subject `failed-events-value`; сервисы-потребители подключают `avrosVersion = "1.4.0"` («Проект avros»).
- Темы `events-dlt` и `devices-dlt`, переменные `KAFKA_*_DLT_TOPIC`, `DEVICES_DLT_*` и subjects `*-dlt-value` удалены, вместо них тема
  `failed-events` («Контракты и Kafka», «Прием событий», «device-collector-service»); исход «в `devices-dlt`» в таблице обработки
  устройств (FR-015, строка 11) — `FailedEvent` с кодом `VALIDATION_FAILED`.
- События и сообщения, не принятые сборщиками, публикуются синхронно, смещение — после публикации; статус лога `FAILED_EVENT`
  вместо `REJECTED` и `DLT`; метрика `devices_dlt_published_total` заменена `failed_events_published_total` («Наблюдаемость»).
- MinIO — в базовом стенде, а не в профиле `platform`; бакеты `failed-events`, `mimir-blocks`, `loki-chunks`, `tempo-traces`, `backups`
  вместо `iot-dlt`, `iot-attachments`; у каждого компонента своя учётка («Запуск»).
- Prometheus удалён: метрики принимает Mimir, Grafana читает из него с прежним `uid: prometheus`; Loki и Tempo хранят данные в MinIO
  («Наблюдаемость»).
- Копии: шарды PostgreSQL и ClickHouse уходят в `backups/` по расписанию, восстановление из MinIO — `make shard-restore FROM=minio`,
  `make clickhouse-restore` («База данных», бэкап).
- `make shard-backup` остаётся для локальной копии: тот же скрипт `shard-backup.sh` вызывает и `make shard-backup` (локальная копия), и backup-runner (копия в MinIO); второй реализации нет (ADR-0017).

Дополнительная часть задания (необязательная, ADR-0019):

- [ ] Команда `make failed-replay KEY=<ключ объекта>` возвращает одно сообщение в исходную тему: байты `key` и `value` без пересериализации, `traceparent` и прочие
  заголовки сохранены, добавлен заголовок `x-replayed-from`; `make failed-replay-test` проходит (`services/failed-events-processor/scripts/replay-test.sh`).
- [ ] Бакет `failed-events`: версии и Object Lock в режиме GOVERNANCE на `FAILED_EVENTS_LOCK_DAYS` суток по умолчанию; удаление версии учёткой процессора и
  администратором без обхода режима отклоняется, `make minio-check` проходит.

Снимки для сдачи (задача T077) лежат в `docs/screenshots/`, перечень — в README, раздел 16: панели Grafana (failed-events-processor,
MinIO, оба сборщика), логи процессора в Loki, содержимое бакетов (`failed-events` с объектом ошибки и его метаданными, `mimir-blocks`, `loki-chunks`, `tempo-traces`, `backups`), пример
объекта ошибки. Сквозная трасса от события в `events` до `s3.put-object` — отдельным снимком после проверки на стенде.

---

# Управление роутерами (router-manager)

Порядок запуска, проверки команд и сценарии отказа — в [README, раздел 24](../README.md).

Что эта часть меняет в уже сделанном (пункты секций выше правятся на месте вместе с кодом, задача T041):

- Сервис `postgres` — в базовом стенде, а не в профиле `platform`; в нём база `iot_commands` router-manager со своей ролью.
- db-migrator: второй набор миграций `router-manager` и отдельный запуск `db-migrator-router-manager`; миграции шардов не меняются.
- Realm `iot-platform`: клиенты `router-manager`, `router-manager-consumer`, `router-manager-reader`.
- Сборка: проект `protos` (публикация в Nexus задачей `protos-publish`), строка `COPY protos/build.gradle.kts` в Dockerfile всех
  подпроектов Gradle.
- Compose и Makefile: сервисы `router-manager` (два экземпляра), `router-emulator` (профиль `emulator`), цели `protos-*`, `rm-*`.
- Redis платформы: ключи `router:cmd:none:v1:{routerId}` и `router:cmd:gen:v1:{routerId}`, `router:sig:v1:{routerId}:{sig}`; канал Pub/Sub `router:cmd:wake:v1` (сообщение — `router_id`, потоковая выдача, ADR-0028).
- Наблюдаемость: Alloy собирает метрики и логи `router-manager` и `router-emulator`; провижининг оповещений Grafana
  (`RouterManagerCommandStuck`) и панель router-manager.
- Плановый Command Service на схемах заменён router-manager; связи Camunda и Device Gateway с командами убраны (ADR-0020).
- Решения сессии 2026-11-30 (spec.md, Clarifications): резерв одноразовости подписи — одно выражение
  `INSERT … ON CONFLICT (router_id, sig_hash) DO UPDATE … WHERE expires_at < now()`, роли `router_manager` выдан
  `UPDATE` на `router_auth_replay` (миграция `V1__router_commands.sql`, ADR-0023, R23); оповещение без рассылки —
  политика `RouterManagerCommandStuck` с интервалом тишины «всегда» (R19); провал подключения к PostgreSQL при создании —
  «команда не создана» (`COMMAND_NOT_CREATED`, R24, ADR-0027).
- Решения сессии 2026-12-03 (spec.md, ревью реализации): режим «резерв PostgreSQL» проверки одноразовости общий для
  экземпляров — отметка в `router_auth_replay_mode` (миграция `V2__router_auth_replay_mode.sql`, `ROUTER_AUTH_MODE_POLL`,
  ADR-0023, R27); строка `command_stuck` пишется вне `LOG_LEVEL`, ошибка записи откатывает публикацию (ADR-0025);
  имя роли в миграциях — плейсхолдер Flyway из `ROUTER_MANAGER_DB_USER` (ADR-0026, R26); `.gitignore` не скрывает
  `internal/adapter/out` (приёмка — на чистой копии ветки).
- Решения сессии 2026-12-04 (spec.md, FR-027, необязательная часть шестого модуля): потоковая выдача `WatchCommands` рядом с
  опросом — protos 1.1.0 (совместимое добавление), сигнал Redis Pub/Sub и резервная проверка `ROUTER_WATCH_FALLBACK_INTERVAL`,
  пределы `ROUTER_WATCH_MAX_STREAMS`/`ROUTER_WATCH_MAX_DURATION` (ADR-0028, R28); `ROUTER_PPROF_ENABLED` (pprof только по
  включению); пул объектов на подписи (`sync.Pool`); эмулятор `EMULATOR_MODE=poll|watch`, нагрузочная проверка `make rm-load`.
  В `.env` стенда добавляются `ROUTER_PPROF_ENABLED`, `ROUTER_WATCH_*`, `EMULATOR_MODE`, `EMULATOR_WATCH_STREAM_TIMEOUT`, `ROUTER_WATCH_SEND_TIMEOUT`, `ROUTER_GRPC_KEEPALIVE_TIME`, `ROUTER_GRPC_KEEPALIVE_TIMEOUT` (значения — в `.env.example`).
- Проверки: `make rm-test`, `make rm-coverage`, `make rm-it`, `make rm-quick-check` — порядок и требования в разделе 24 README;
  потоковая выдача и нагрузочный прогон — разделы 24.11 и 24.12, результаты прогона — `docs/load/router-manager-load.md`
  (числа стенда вносятся только после реального прогона).
- Снимки стенда (раздел 24.10 README): панель router-manager при работающем эмуляторе —
  `docs/screenshots/grafana-router-manager.png`; трасса опроса в Tempo — `docs/screenshots/tempo-trace-router-poll.png`;
  сработавшее оповещение `RouterManagerCommandStuck` — `docs/screenshots/grafana-alert-router-manager-command-stuck.png`.

## События и API-оркестратор

Дизайн: [требования и критерии](../specs/004-events-and-orchestration/spec.md),
[план](../specs/004-events-and-orchestration/plan.md), [задачи](../specs/004-events-and-orchestration/tasks.md),
[анализ и указатель ADR](../specs/004-events-and-orchestration/analyze-report.md).
Для каждого шага: [точка отказа, ожидаемое состояние и проверка](../specs/004-events-and-orchestration/recovery.md).

- [ ] Дизайн принят: [диаграммы](../diagrams/).
- [ ] Event-service читает ClickHouse без прав записи, ограничивает период и размер страницы, отвечает 202 только после Kafka ack.
- [ ] Оркестратор — единственный публичный пользовательский API. Проверены вход, отпечаток, обновление и выход из сессии,
  роли и отказ внутренних API без сервисного токена. Составное чтение различает пустую страницу и недоступность событий.
- [ ] После 202 до первого SET процесс остановлен и запущен заново. Без повторного POST выполняется ровно один SET
  с исходными `operationId`, `deviceId` и `targetVersion` из `UpdateAccepted` (AC-01).
- [ ] Сага восстанавливается после перезапуска. Проверены повтор ключа, отказы шагов и компенсации, гонка отмены с выдачей;
  неизвестный исход и неотменяемая команда не отображаются как успешный откат.
- [ ] Проверены бюджет времени, открытый circuit breaker, насыщение bulkhead и 429. Тесты домена, ArchUnit и
  интеграционные проверки проходят; чистый Compose запускается без ручной настройки и без секретов в Git.
- [ ] README описывает запуск и воспроизведение отказа саги. Приложены панели RED/USE всех приложений, сквозная трасса
  компенсации и обезличенная запись сессии без токенов.
- [ ] Свежие снимки RED/USE обновлённых дашбордов: `docs/screenshots/grafana-device-service.png`,
  `grafana-device-collector.png`, `grafana-device-collector-operations.png`, `grafana-events-collector.png`,
  `grafana-events-collector-failed-events.png`, `grafana-failed-events-processor.png`, `grafana-router-manager.png`.
