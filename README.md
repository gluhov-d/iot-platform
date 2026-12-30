# IoT Platform — events-collector-service, device-collector-service, device-service, failed-events-processor и router-manager

Учебная микросервисная платформа сбора телеметрии IoT-устройств. Сервисы:

* **events-collector-service** (ECS) — приём событий из Kafka, хранение в ClickHouse и публикация данных
  устройств в тему `devices` через outbox;
* **device-collector-service** (DCS) — реестр устройств: читает `devices` и пишет в шардированный PostgreSQL
  через ShardingSphere-Proxy (два шарда, у каждого шарда реплика только для чтения);
* **device-service** (DS) — REST-API управления устройствами: `GET/POST/PUT/DELETE /api/v1/devices`; запись — командой
  в `devices` (202 после подтверждения Kafka), чтение — из Redis и реплик шардов; доступ — сервисные токены Keycloak;
* **failed-events-processor** (FEP) — читает единую тему `failed-events` и пишет каждую ошибку одним JSON-объектом в MinIO
  (бакет `failed-events`); смещение подтверждается только после записи.
* **router-manager** (RM) — команды роутерам: администратор создаёт команду по gRPC (сервисный токен Keycloak),
  роутер сам забирает её опросом и сообщает результат; команды хранятся в PostgreSQL (база `iot_commands`),
  негативный кэш опроса — в Redis, зависшие команды переводятся в FAILED и дают оповещение в Grafana (раздел 24).

Где что искать: **порядок запуска** — раздел 10; **как проверить, на какой шард попал `deviceId`** — раздел 21;
реестр устройств — раздел 19; API устройств (device-service) — раздел 22; шарды, Proxy, миграции, реплики и резервные
копии — раздел 20; **ошибки, `failed-events` и архив в MinIO — раздел 23**; наблюдаемость и снимки экрана — раздел 16;
диаграммы — раздел 17; **управление роутерами (команды, опрос, зависшие команды) — раздел 24**;
критерии приёмки — `docs/definition-of-done.md`.

---

## 1. Назначение events-collector-service

`events-collector-service`:

1. читает события устройств из Kafka-темы `events` (Avro `DeviceEvent` с блоком данных устройства, Schema Registry);
2. проверяет обязательные поля;
3. сохраняет каждое событие в ClickHouse (`iot_platform.device_events`), вместе со снимком устройства;
4. создаёт outbox-запись (`iot_platform.device_outbox`) — намерение опубликовать устройство;
5. подтверждает offset **только после** записи в обе таблицы;
6. фоновой задачей публикует `DeviceInfo` в тему `devices` — только если устройство новое или
   изменились его данные (отпечаток SHA-256 в Redis); один активный публикатор через Redis-аренду;
7. отдаёт метрики в формате Prometheus (их собирает Alloy и пишет в Mimir), JSON-логи и трассировки OTLP.

### Гарантии

| Что | Гарантия |
|---|---|
| приём события в ClickHouse | at-least-once |
| публикация `deviceId` в `devices` | at-least-once |
| дубликаты | допустимы (гасятся `ReplacingMergeTree` и `FINAL`; потребители `devices` обязаны быть идемпотентными) |
| неизменные данные устройства | в `devices` не публикуются: уходит только новое устройство или изменившийся отпечаток |
| потеря валидного входного события | недопустима |

Общей транзакции между Kafka, ClickHouse и Redis нет, поэтому порядок шагов выбран так,
чтобы любой сбой приводил к **повтору**, а не к потере:

* `insert device_events` → `insert device_outbox` → `ack`. Падение до ack — сообщение будет прочитано
  снова, повторные строки схлопнутся по ключу сортировки.
* Начальная версия outbox — константа `state_version = 1`. Повторная доставка уже опубликованного
  события вставит `v1 NEW`, которая проиграет существующей `v2 SENT`, и состояние не откатится.
* Публикация: `send` (синхронно, `acks=all`) → одна атомарная запись в Redis (`SADD devices:published`,
  `HSET devices:snapshot-at` и `HSET devices:fingerprint` под проверкой аренды) → версия `SENT`. Падение между шагами даёт повторную отправку, но устройство не может оказаться «опубликованным»
  без сообщения в Kafka.

**Невалидные и недесериализуемые сообщения** (не Avro, схемы нет в Schema Registry, не прошли валидацию)
не повторяются: обработчик ошибок публикует `FailedEvent` в единую тему `failed-events` — с исходными байтами `key` и
`value` (они сохраняются до разбора Avro в заголовках `x-raw-key` и `x-raw-value`), кодом и типом ошибки, координатами
исходного сообщения и `traceId` — и только после подтверждения брокера (`acks=all`) подтверждает offset `events`.
Не удалось опубликовать (тема недоступна, истёк `FAILED_EVENTS_PUBLISH_TIMEOUT`) — сообщение остаётся неподтверждённым и
обрабатывается снова: раздел не идёт дальше, пока ошибка не сохранена. Лог — со `status=FAILED_EVENT`. Объект в MinIO по
записи `failed-events` пишет failed-events-processor (раздел 23); возврат сообщения в исходную тему — необязательная
часть, не реализована.

**Ошибка записи в ClickHouse** и непредвиденная ошибка обработки повторяются `EVENTS_MAX_ATTEMPTS` раз (по
умолчанию 3, включая первую попытку) с паузой `EVENTS_RETRY_INTERVAL` перед второй попыткой (по умолчанию 1 с;
дальше пауза растёт в `EVENTS_RETRY_MULTIPLIER` раз, по умолчанию 2: 1 с, 2 с). Не получилось — в `failed-events` уходит `FailedEvent` с кодом `STORAGE_UNAVAILABLE` (тип
`TRANSIENT`), offset подтверждается после ответа брокера, следующие сообщения раздела обрабатываются.

Остальные тайм-ауты и размеры тоже заданы переменными окружения (значения по умолчанию - в `.env.example`):

| Переменная | Назначение | По умолчанию |
|---|---|---|
| `CLICKHOUSE_POOL_SIZE`, `CLICKHOUSE_CONNECTION_TIMEOUT_MS` | пул соединений с ClickHouse и ожидание свободного соединения, мс | `5`, `30000` |
| `REDIS_TIMEOUT` | тайм-аут команд Redis | `2s` |
| `KAFKA_SEND_TIMEOUT` | сколько публикация одного сообщения outbox ждёт подтверждения брокера | `20s` |
| `KAFKA_PRODUCER_MAX_BLOCK_MS`, `KAFKA_PRODUCER_REQUEST_TIMEOUT_MS`, `KAFKA_PRODUCER_DELIVERY_TIMEOUT_MS` | продюсер Kafka: блокировка при отправке, ответ брокера, общий срок доставки, мс | `5000`, `5000`, `15000` |
| `OUTBOX_BATCH_SIZE`, `OUTBOX_MAX_ATTEMPTS`, `OUTBOX_LEASE_TTL_MS`, `OUTBOX_PUBLISH_INTERVAL_MS` | публикация outbox: размер пачки, попытки, срок аренды, период, мс | `100`, `10`, `30000`, `2000` |
| `FAILED_EVENTS_PUBLISH_TIMEOUT`, `FAILED_EVENTS_MAX_BLOCK_MS`, `FAILED_EVENTS_REQUEST_TIMEOUT_MS`, `FAILED_EVENTS_DELIVERY_TIMEOUT_MS` | публикация `FailedEvent`: ожидание ответа брокера, блокировка, ответ брокера, общий срок доставки (отдельный продюсер, не outbox) | `15s`, `5000`, `5000`, `15000` |

**Schema Registry недоступен** (таймаут, обрыв соединения, ответ 5xx при десериализации) повторяется без
ограничения числа попыток с экспоненциальной паузой до 10 с: это сбой инфраструктуры, а не сообщения, и иначе в
`failed-events` ушли бы все сообщения подряд. Что повторять, а что публиковать в `failed-events`, решает
`KafkaErrorClassifier`.

**Данные устройства и дедупликация.** `DeviceEvent` несёт блок `device` (снимок `DeviceSnapshot`: имя, ОС и её
версия, версия прошивки и остальные поля). Публикатор в `devices` считает отпечаток данных устройства —
SHA-256 от набора полей, описывающих само устройство, без `lastSeenAtMs` и показаний сенсоров, которые меняются с
каждым событием (`DeviceFingerprint`, формат `device-fingerprint-v1`). Сообщение в `devices` уходит, только если
устройство новое (`CREATED`) или отпечаток отличается от сохранённого в Redis `devices:fingerprint` (`UPDATED`);
иначе запись outbox получает статус `SENT` с исходом аудита `SKIPPED`. Новый отпечаток сохраняется только после
подтверждения Kafka, поэтому сбой отправки не «теряет» изменение.

## 2. Место сервиса в платформе

```
устройства → Device Collector → [events] → events-collector-service → ClickHouse
                                    │                 └─ outbox → [devices] → device-collector-service → ShardingSphere-Proxy
                                    │                                   │                                    ├─ shard_0 → реплика
                                    │                                   │                                    └─ shard_1 → реплика
                                    └─ невалидные и необработанные ─────┴─→ [failed-events] → failed-events-processor → MinIO
                                                                                                    (бакет failed-events)
```

Необработанные сообщения обоих сервисов уходят в одну тему `failed-events`; процессор пишет по объекту на сообщение в
MinIO. Там же лежат данные наблюдаемости (Mimir, Loki, Tempo) и копии баз (раздел 23). Схемы Avro для всех тем лежат в
проекте `avros` (раздел 6). Целевая архитектура платформы — контекстная и контейнерная диаграммы, устройство
сервисов — диаграммы компонентов и последовательностей; все в Mermaid (раздел 17).

## 3. Стек и версии

| Компонент | Версия |
|---|---|
| Java | 25 (Gradle toolchain, JDK скачивается автоматически через foojay) |
| Spring Boot | 4.0.3 (Spring Framework 7.0, Spring for Apache Kafka 4.0) |
| Apache Kafka | 4.2.0, KRaft (`apache/kafka:4.2.0`) |
| Kafka UI (профиль `tools`) | kafbat/kafka-ui v1.5.0 |
| Sonatype Nexus Repository Community Edition (базовый стенд) | 3.96.5 |
| Confluent Schema Registry | 8.2.4 |
| ClickHouse | 26.2.19 (`clickhouse/clickhouse-server:26.2.19-alpine`, на Apple M4 — `linux/amd64`, см. «Типовые проблемы»), JDBC `clickhouse-jdbc` 0.9.9 |
| Redis Open Source | 8.6.7 |
| PostgreSQL (шарды реестра устройств и их реплики) | 18.6 (`postgres:18.6-alpine`) |
| Apache ShardingSphere-Proxy | 5.5.3 (`apache/shardingsphere-proxy:5.5.3`), агент метрик — из образа |
| Flyway (db-migrator) | 12.11.0 |
| Avro | 1.12.1 |
| Lombok | 1.18.42 (версию задаёт Spring Boot) |
| Docker Compose | v2, Compose Specification (без поля `version`) |
| Grafana / Mimir / Loki / Tempo / Alloy | 11.2.0 / 3.2.6 / 3.1.1 / 2.6.0 / v1.4.2 |
| MinIO (`pgsty/minio`) и клиент `mc` (`pgsty/mc`) | RELEASE.2026-08-04T00-00-00Z / RELEASE.2026-11-12T00-00-00Z |
| AWS SDK for Java v2 (S3, failed-events-processor) | 2.59.7 |
| Avro-схемы (`avros`, артефакт в Nexus) | 1.6.0 (`DeviceInfo.agentVersionChange` с 1.6.0; `FailedEvent`; поле `headerList` с 1.5.0) |
| kafka-exporter | v1.9.0 |
| postgres-exporter (шарды и реплики; платформенный экспортёр `postgres` — v0.15.0) | v0.20.1 (v0.15.0 не работает с PostgreSQL 18) |
| Testcontainers | 2.x (версию задаёт Spring Boot) |
| JaCoCo | 0.8.14 |

Ни один образ не использует тег `latest`. Все версии — в `.env.example`.

## 4. Структура репозитория

```
iot-platform/
 ├── avros/# Gradle-проект :avros -> артефакт avros (публикуется в Nexus), все Avro-схемы платформы
│   ├── Dockerfile                     # образ одноразовых задач avros-publish и schema-register
│   ├── build.gradle.kts               # генерация классов, jar со схемами, проверки совместимости (Nexus, SR), maven-publish, регистрация в SR
│   ├── scripts/
│   │   ├── container-publish.sh       # задача compose avros-publish: публикация в Nexus
│   │   ├── container-register.sh      # задача compose schema-register: регистрация схем в Schema Registry
│   │   ├── publish.sh                 # то же с хоста + тег релиза (make avros-release)
│   │   ├── check.sh                   # проверки схем без публикации: Nexus и Schema Registry (make avros-check)
│   │   ├── bootstrap.sh               # выпущенные версии из тегов avros/v* -> Nexus (make avros-bootstrap)
│   │   ├── schema-subjects.sh         # subject'ы Schema Registry (тема-value=ИмяЗаписи), общие для проверки и регистрации (source)
│   │   └── nexus-env.sh               # общая часть: Nexus, публикатор, Schema Registry и subject'ы из .env (source)
│   └── avro/                          # Avro-контракты — единый источник для кодогенерации
│       ├── device-event.avsc          # DeviceEvent (+ блок данных устройства)
│       ├── device-info.avsc           # DeviceInfo
│       ├── device-snapshot.avsc       # DeviceSnapshot: имя, ОС, версия ОС, прошивка и остальные поля устройства
│       └── failed-event.avsc          # FailedEvent: необработанное сообщение с исходными байтами (тема failed-events)
├── diagrams/                          # все диаграммы - Mermaid (раздел 17)
│   ├── context.mmd, containers.mmd    # контекст и контейнеры платформы
│   ├── component-events-collector.mmd, sequence-ingest.mmd, sequence-outbox-publish.mmd   # ECS
│   ├── component-device-collector.mmd, dcs-{success,duplicate,error,operations}-sequence.mmd   # DCS
│   ├── component-failed-events-processor.mmd, fep-error-to-minio-sequence.mmd             # FEP: ошибка -> объект в MinIO
│   └── component-device-service.mmd, ds-{read,write,cache-consistency}-sequence.mmd       # DS (раздел 22)
├── docs/
│   ├── definition-of-done.md          # критерии приёмки со ссылками на файлы и тесты
│   └── screenshots/                   # снимки экрана Grafana и трейсов Tempo (раздел 16)
├── infrastructure/
│   ├── docker-compose.yaml            # стенд: базовый + профили observability, platform, tools
│   ├── .env -> ../.env                # симлинк на корневой .env (сам .env в Git не хранится)
│   ├── init/
│   │   ├── kafka/init-topics.sh       # создание тем events, devices, failed-events; удаление прежних events-dlt и devices-dlt (контейнер kafka-init)
│   │   ├── nexus/init-nexus.sh        # пароль admin, EULA, пользователь публикации контрактов (контейнер nexus-init)
│   │   ├── clickhouse/01-schema.sh    # база iot_platform, таблицы device_events и device_outbox
│   │   ├── clickhouse/02-audit.sh     # таблица аудита публикаций device_publication_audit
│   │   ├── clickhouse/03-device-snapshot.sh, 04-device-profile.sh   # колонки снимка и данных устройства (ADD COLUMN IF NOT EXISTS)
│   │   ├── minio/init.sh              # бакеты, учётки, политики по префиксам, ILM, Object Lock (контейнер minio-init)
│   │   ├── shards/shard-replication-init.sh   # роли replicator и exporter, слоты репликации (задача shard-replication-init)
│   │   ├── shards/replica-entrypoint.sh       # первый старт реплики: pg_basebackup с шарда, режим standby
│   │   └── postgres/                  # профиль platform (окружение платформы)
│   └── config/
│       ├── grafana/{provisioning,dashboards}   # дашборды ECS, DCS, DS, failed-events-processor, MinIO, Kafka, PostgreSQL, Proxy и шардов
│       ├── mimir/mimir.yaml           # метрики вместо Prometheus: блоки в бакете mimir-blocks (ADR-0016)
│       ├── loki/loki-config.yaml      # чанки и индекс в бакете loki-chunks
│       ├── tempo/tempo.yaml           # блоки трейсов в бакете tempo-traces
│       ├── alloy/config.alloy         # логи, OTLP-трейсы и метрики сервисов -> Loki, Tempo, Mimir
│       ├── minio/{check.sh,policies,ilm}      # проверка прав и сроков (make minio-check), политики учёток, правила ILM
│       ├── observability/check.sh     # проверка наблюдаемости (make obs-check)
│       ├── backup-runner/             # образ и скрипты копий PostgreSQL и ClickHouse в MinIO (cron, make backup)
│       ├── shardingsphere/            # Proxy: global.yaml, database-devices.yaml (шаблоны), render-config.sh, proxy-sql.sh
│       ├── shardingsphere-agent/agent.yaml    # метрики Proxy в формате Prometheus (их собирает Alloy)
│       └── postgres/                  # pg_hba.conf шардов, replication-status.sh, shard-backup.sh, shard-restore.sh, shard-lib.sh
├── services/events-collector-service/ # модуль многомодульной Gradle-сборки
│   ├── build.gradle.kts, lombok.config
│   ├── Dockerfile                     # сборка из корня репозитория; контракты - из Nexus хоста
│   ├── scripts/check-local.sh         # быстрая проверка стенда
│   └── src/{main,test}/...
├── services/device-collector-service/ # реестр устройств (раздел 19): Dockerfile, build.gradle.kts, scripts/quick-check.sh, src/{main,test}/...
├── services/device-service/           # API устройств (раздел 22): Dockerfile, build.gradle.kts, scripts/quick-check.sh, src/{main,test}/...
├── services/failed-events-processor/  # архив ошибок в MinIO (раздел 23): Dockerfile, build.gradle.kts, scripts/quick-check.sh, src/{main,test}/...
├── services/device-service-client/     # клиент API: OpenAPI-контракт src/main/openapi/device-service.yaml; DTO и интерфейсы генерируются при сборке, в Git не попадают; scripts/publish.sh
├── services/db-migrator/              # Flyway: миграции db/migration/devices (V1, V2...) применяются к каждому шарду (раздел 20)
├── settings.gradle.kts, gradlew       # корень сборки: include("services:events-collector-service", "services:device-collector-service", "services:db-migrator", "services:device-service-client", "services:device-service", "services:failed-events-processor", "avros")
├── gradle.properties                  # nexusUrl - адрес Nexus для обоих Gradle-проектов
├── Makefile
├── .env.example
└── README.md
```

**Расположение относительно задания.** Раскладка `infrastructure/` сохранена из окружения платформы, поэтому часть путей
отличается от разделов 5 и 22 задания:

| В задании | В репозитории |
|---|---|
| `infrastructure/compose.yaml` (раздел 14) | `infrastructure/docker-compose.yaml` (как в разделе 22) |
| `infrastructure/kafka/init-topics.sh` | `infrastructure/init/kafka/init-topics.sh` |
| `infrastructure/clickhouse/init/01-create-database.sql`, `02-device-events.sql`, `03-device-outbox.sql` | `infrastructure/init/clickhouse/01-schema.sh` — тот же DDL из раздела 8 одним скриптом; имя базы — из `CLICKHOUSE_DATABASE` (по умолчанию `iot_platform`); в `device_outbox` по согласованию с преподавателем добавлены `trace_id` и `span_id` для сквозного трейса |
| `infrastructure/{prometheus,grafana,loki,tempo,alloy}/...` | `infrastructure/config/{grafana,mimir,loki,tempo,alloy,minio}/...`: метрики хранит Mimir, не Prometheus (ADR-0016) |
| `infrastructure/postgres/...` | шарды, Proxy и скрипты резервного копирования — `infrastructure/init/shards/`, `infrastructure/config/{shardingsphere,postgres}/` |
| `services/events-collector-service/settings.gradle.kts`, свой `gradlew` | многомодульная сборка: `settings.gradle.kts` и `gradlew` в корне |
| `application.yml`, `application-local.yml`, `application-docker.yml` | те же профили с расширением `.yaml` |
| namespace Avro `com.proselyte.platform.events.avro` | `com.github.gluhov.iotplatform.events.avro` (поля и типы схем — как в задании) |

Пакеты events-collector-service (`com.github.gluhov.iotplatform.eventscollector`); пакеты device-collector-service — в разделе 19:

| Пакет | Содержимое |
|---|---|
| `domain.model` | `DeviceEventRecord`, `OutboxRecord` (версии и переходы), `OutboxStatus`, `OutboxPolicy`, `PublishOutcome`, `BatchResult`, `PublicationAuditRecord` |
| `domain.exception` | `InvalidEventException` (не повторяется), `EventPersistenceException` (повторяется) |
| `domain.port.in` / `out` | `IngestEventUseCase`, `PublishOutboxUseCase` / репозитории (события, outbox, аудит), аренда, учёт устройств, публикатор, метрики |
| `domain.service` | `EventIngestionService`, `OutboxPublishingService`, `DeviceEventValidator`, `DeviceEventMapper`, `DeviceFingerprint` (отпечаток данных устройства) |
| `adapter.in.kafka` | `KafkaEventListener` — принять, передать в сервис, ack |
| `adapter.in.scheduler` | `OutboxPublisherJob` |
| `adapter.out.clickhouse` | `ClickHouseEventRepository`, `ClickHouseOutboxRepository`, `ClickHousePublicationAuditRepository` |
| `adapter.out.kafka` | `KafkaDeviceInfoProducer`, `DeviceInfoPublishException`, `FailedEventRecoverer` (публикация `FailedEvent`, отдельный продюсер) и `FailedEventRecovererConfig` |
| `adapter.out.redis` | `RedisLeaseService`, `RedisPublishedDeviceStore` |
| `support` | `MetricsFacade` |
| `config` | `KafkaProperties`, `OutboxProperties`, `AppPropertiesConfig` (бины `Clock`, `OutboxPolicy`), `KafkaConfig` (обработчик ошибок и публикация в `failed-events`), `KafkaErrorClassifier` (повторить или в `failed-events`), `RawKeepingDeserializer` (исходные байты до разбора Avro), `StrictUtf8StringDeserializer`, `ObservationConfig`, `SchedulingConfig` |

Доменные сервисы — бины Spring (`@Service`, `@Component`), но зависят только от портов: Kafka, ClickHouse
и Redis подключаются через адаптеры.

## 5. Kafka-темы

| Тема | Назначение | Ключ | cleanup.policy | Разделы | RF |
|---|---|---|---|---|---|
| `events` | сырой поток событий устройств | `deviceId` | `delete` | 3 | 1 |
| `devices` | `DeviceInfo`: данные устройства от events-collector-service (`operation` не задан) и команды CREATE / UPDATE / DELETE от device-service | `deviceId` | `delete` (`retention.ms` = `KAFKA_DEVICES_RETENTION_MS`, 30 суток) | 3 | 1 |
| `failed-events` | необработанные сообщения обоих сервисов: `FailedEvent` (Avro) с исходными байтами — невалидные, нечитаемые и не записанные в хранилище за `EVENTS_MAX_ATTEMPTS` / `DEVICES_MAX_ATTEMPTS` попыток | `<тема>-<раздел>-<смещение>` исходного сообщения | `delete` (`retention.ms` = `KAFKA_FAILED_EVENTS_RETENTION_MS`, 14 суток), без `retention.bytes` | 3 | 1 |

* Ключ `deviceId` у `events` и `devices` обязателен: события одного устройства попадают в один раздел и читаются по порядку.
  У `failed-events` порядок не нужен, ключ — координаты исходного сообщения (раздел 23).
* Тема `devices` не сжимается (ADR-0011). Сжатие оставляло на ключ последнее сообщение и стирало порядок: команда
  `DELETE`, за которой пришёл снимок роутера, исчезала, и отставший или перечитывающий обработчик возвращал удалённое
  устройство. С политикой `delete` сообщения ключа лежат целиком и по порядку, пока не выйдут за срок хранения.
* `cleanup.policy=delete` и `retention.ms` темы `devices` задаёт `kafka-init` при каждом запуске
  (`kafka-configs --alter`, настройка `min.compaction.lag.ms` снимается), поэтому и на уже созданной теме политика
  исправляется. Копия шардов старше срока хранения — предупреждение `shard-restore.sh`.
* Смещения группы device-collector-service — без тихого сброса (`auto-offset-reset: none`, ADR-0011). Раздел без
  смещения (новая группа, новый раздел) читается с начала темы. Раздел, добавленный к теме у работающей группы
  (`kafka-topics --alter --partitions`), сервис начинает читать с начала сам, без перезапуска и при любом числе
  экземпляров: `Consumer` обёрнут (`NoOffsetRecoveringConsumer`), на `NoOffsetForPartitionException` в `position()` и
  `poll()` делается `seekToBeginning` для этих разделов (ADR-0011, R18). Новый раздел потребитель замечает при
  обновлении метаданных — не позже `DEVICES_CONSUMER_METADATA_MAX_AGE_MS`. Если смещение группы вне диапазона темы — обработчик
  отстал дольше срока хранения или группе вернули смещение копии старше срока, — часть сообщений удалена до обработки:
  обработчик останавливается, в логе ERROR `Committed offset is out of range`, health сервиса `DOWN` (контейнер
  unhealthy). Health `DOWN` и при остановке обработчика `devices` по любой другой причине. С `earliest` он молча перешёл бы на самое раннее сохранённое сообщение и, например, применил бы событие
  роутера после потерянного `DELETE` администратора. Выход: восстановить шарды из свежей копии (`make shard-restore`
  выставит смещения группы из её manifest) либо осознанно сдвинуть смещение группы
  (`kafka-consumer-groups --reset-offsets`) и перезапустить сервис.
* Хранение не заменяет идемпотентность потребителей: повторная доставка и повторное чтение темы дают тот же результат.
* Темы создаёт одноразовый контейнер `kafka-init` скриптом `infrastructure/init/kafka/init-topics.sh`
  после `kafka: service_healthy`; оба сервиса стартуют только после `kafka-init: service_completed_successfully`.
  Имена тем — переменные `KAFKA_EVENTS_TOPIC`, `KAFKA_DEVICES_TOPIC`, `KAFKA_FAILED_EVENTS_TOPIC`; срок хранения `failed-events` —
  `KAFKA_FAILED_EVENTS_RETENTION_MS`.
* Прежние темы `events-dlt` и `devices-dlt` `kafka-init` удаляет вместе с сообщениями (`--if-exists`, повторный запуск безопасен).
  **На стенде с нужными данными в DLT** сначала вычитать их: удаление необратимо.
  Автосоздание тем брокером выключено (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`).

## 6. Avro-схемы (avros)

| Файл | Запись | Поля |
|---|---|---|
| `avros/avro/device-event.avsc` | `DeviceEvent` | `eventId`, `deviceId`, `timestampMs` (Unix ms), `eventType`; необязательные, `default: null`: `device` (`DeviceSnapshot`), `sourceSystem`, `payload` |
| `avros/avro/device-info.avsc` | `DeviceInfo` | `deviceId`, `emittedAtMs` (время публикации); `eventType` (`DeviceUpsertEventType`, `default: SNAPSHOT`); необязательные: `eventId`, `eventTimeMs`, `device` (`DeviceSnapshot`), `operation` (`OperationType`, с 1.3.0; `null` по умолчанию), `sourceSystem`, `payload`, `agentVersionChange` (`AgentVersionChange`, с 1.6.0; `null` по умолчанию) |
| `avros/avro/device-snapshot.avsc` | `DeviceSnapshot` | данные устройства: `deviceId`, `tenantId`, `deviceType`, `status` (`DeviceStatus`), `settings`, `sensors`, `attributes`; необязательные: `ownerId`, `serialNumber`, `manufacturer`, `model`, `firmwareVersion`, `name`, `osName`, `osVersion`, `registeredAtMs`, `lastSeenAtMs` |
| `avros/avro/failed-event.avsc` | `FailedEvent` (с 1.4.0; `headerList` с 1.5.0) | `sourceService`, `sourceTopic`, `sourcePartition`, `sourceOffset`, `sourceTimestamp`, `failedAt`, `errorCode` (`ErrorCode`, `default: UNKNOWN`), `errorType` (`ErrorType`, `default: PERMANENT`), `description`, `attempts`; необязательные: `traceId`, `key` и `value` (исходные байты), `headers` (устарело с 1.5.0, для читателей 1.4.0), `headerList` (с 1.5.0: заголовки по порядку, с повторами и `null`), `deviceId` (раздел 23) |

Версии: `1.0.0` — схемы приёма событий; `1.1.0` — снимок устройства (`DeviceSnapshot`, блок `device` в `DeviceEvent`
и `DeviceInfo`); `1.2.0` — имя, операционная система и её версия (`name`, `osName`, `osVersion`); `1.3.0` — `operation` в `DeviceInfo`
(`CREATE` / `UPDATE` / `DELETE` от device-service; `null` у событий роутера); `1.6.0` — `agentVersionChange` в `DeviceInfo`
(`operationId`, `stepId`, `action`, `targetVersion`; `null` по умолчанию). Новые поля
необязательные и со значением по умолчанию, существующие не удалялись и не переименовывались: сообщение предыдущей
версии читается новой схемой и наоборот (в сервисах это проверяет `ContractCompatibilityTest`).

Namespace — `com.github.gluhov.iotplatform.events.avro`. Классы `SpecificRecord` сервис получает зависимостью
`com.github.gluhov.iotplatform:avros:<avrosVersion>` из Nexus (`avrosVersion` — в
`services/*/build.gradle.kts`, сейчас `1.6.0` во всех сервисах — явная версия, без `+` и диапазонов); сервис классы
не генерирует.
`stringType = String`: иначе поля были бы `CharSequence`, при чтении приходил бы `org.apache.avro.util.Utf8`
и `equals` со строкой ломался бы.

Группа `com.github.gluhov.iotplatform` подключена через `exclusiveContent`: её Gradle ищет только в Nexus
(`/repository/maven-public/`), а остальные зависимости — только в Maven Central и Confluent, поэтому контракт
нельзя подменить одноимённым артефактом из публичного репозитория. Адрес Nexus — свойство `nexusUrl`
в корневом `gradle.properties` (`http://localhost:8091`); при другом `NEXUS_PORT` — `-PnexusUrl=…` или
`ORG_GRADLE_PROJECT_nexusUrl`. Для первой загрузки контрактов Nexus должен быть поднят и доступен на хосте
(`make nexus-up LOCAL_PORTS=yes`: без `LOCAL_PORTS=yes` порт Nexus на хост не публикуется, с ним — только на `127.0.0.1`),
дальше они лежат в кеше Gradle.

Схемы собирает отдельный Gradle-проект `:avros` — библиотека
`com.github.gluhov.iotplatform:avros` (версия в `avros/build.gradle.kts`, сейчас `1.3.0`):

* классы генерируются одним `SchemaParser` на все файлы — схема может ссылаться на тип из другого файла
  по имени, а повторное объявление одного полного имени (например, двух `DeviceInfo`) роняет сборку;
* в jar рядом с классами лежат сами схемы (`avro/*.avsc`) — по ним проверяется совместимость новой версии;
* Avro (`org.apache.avro:avro`) подключён как `api`: потребитель получает его транзитивно;
* `publish` выкладывает jar, sources, pom и Gradle module metadata в Nexus:
  релизы — в `maven-releases`, версии `-SNAPSHOT` — в `maven-snapshots`. Адрес — `-PnexusUrl`
  (по умолчанию `http://localhost:8091`), учётная запись — `ORG_GRADLE_PROJECT_nexusUsername` и
  `ORG_GRADLE_PROJECT_nexusPassword`; в репозитории их нет. Выпущенную версию Nexus перезаписать не даст.

```bash
./gradlew :avros:build    # build/libs/avros-<версия>.jar и -sources.jar; Nexus не нужен
```

#### Конвейер публикации

```bash
make nexus-up LOCAL_PORTS=yes   # только Nexus (make up поднимает его сам); порт на 127.0.0.1 на время публикации с хоста
make registry-up LOCAL_PORTS=yes # Kafka и Schema Registry: без неё публикация в Nexus не выполняется (ниже её поднимают сами цели avros-*)
make avros-check LOCAL_PORTS=yes # разбор схем + совместимость с Nexus и со Schema Registry (без публикации)
make avros-release LOCAL_PORTS=yes # проверки -> сборка -> публикация (avros/scripts/publish.sh)
make avros-up LOCAL_PORTS=yes # вручную опубликовать текущую версию через Compose, сохранив порты для хостовых команд
make avros-bootstrap LOCAL_PORTS=yes # выпущенные версии из git-тегов, которых нет в Nexus (если сервис закреплён на старой версии)
```

Хостовые цели (`avros-check`, `avros-release`, `avros-bootstrap`, а также `make ds-client-release`) обращаются к
`http://localhost:${NEXUS_PORT}` (первые три — ещё и к Schema Registry), поэтому их запускают с `LOCAL_PORTS=yes` на время
публикации: без него базовый Compose не публикует эти порты на хосте, а `infrastructure/docker-compose.local.yaml`
открывает их только на `127.0.0.1`. Контейнерным задачам `make avros-up` и `make protos-up` хостовые порты не нужны.

`avros-release` берёт порт Nexus и учётную запись публикатора (`NEXUS_PUBLISH_USER`/`NEXUS_PUBLISH_PASSWORD`),
порт Schema Registry и имена тем из `.env` в том виде, как их разбирает Compose, проверяет, что Nexus принимает запись
и Schema Registry отвечает, и запускает `:avros:build :avros:publish`. Пароль передаётся Gradle через окружение —
в командной строке и выводе его нет. Обе проверки — `checkAvrosCompatibility` (Nexus) и `checkRegisteredSchemas`
(Schema Registry, ниже) — встроены в `publish` как зависимости, поэтому прямой `./gradlew :avros:publish` их тоже
не обходит: обе завершаются **до** загрузки артефакта в Nexus. Проверка по Nexus:

1. разбирает все `avros/avro/*.avsc` одним парсером;
2. находит последнюю выпущенную версию в `maven-releases` (`maven-metadata.xml`); если её нет — первая публикация,
   сравнивать не с чем;
3. отклоняет версию, которая уже выпущена или не больше последней (`-SNAPSHOT` тоже должен быть больше);
4. сверяет каждую запись со схемами `avro/*.avsc` из jar последней версии (`org.apache.avro.SchemaCompatibility`).

Уровень — `-PcompatibilityLevel`, по умолчанию `FULL`: новая схема читает данные старой и наоборот. Сервисы
переходят на новую версию контрактов независимо друг от друга, поэтому нужны оба направления; `BACKWARD` —
только то, что проверяет Schema Registry. Совместимые изменения — новое поле с `default` (например,
`["null", "string"]` с `null`), удаление поля, у которого был `default`. Удалённая схема или несовместимое
изменение — ошибка с перечнем полей; пропускается оно, только если поднята старшая версия (с предупреждением).

**Проверка по Schema Registry** (`checkRegisteredSchemas`, обязательная часть публикации). Проверка по Nexus смотрит
только на последнюю выпущенную версию, а история Nexus и Schema Registry может расходиться: несовместимая версия
попала бы в `maven-releases` (выпущенную версию не исправить), и только потом `schema-register` отказался бы её
регистрировать и остановил запуск сервисов. Поэтому до загрузки в Nexus текущие схемы (`SCHEMA$` сгенерированных
классов, как их регистрирует `registerSchemas`) сверяются со **всеми** версиями, зарегистрированными в subject
платформы, в обе стороны (`FULL`; для Schema Registry это `FULL_TRANSITIVE`, уровень — тот же `-PcompatibilityLevel`):

* subject берутся из `-PschemaSubjects` (`тема-value=ИмяЗаписи`; `avros/scripts/schema-subjects.sh`) — те же четыре,
  что регистрирует `schema-register`; адрес — `-PschemaRegistryUrl`. Скрипты и compose передают их сами;
* subject ещё не зарегистрирован (чистая Schema Registry) — сравнивать не с чем, проверка проходит;
* нет `-PschemaRegistryUrl`, Schema Registry недоступна или схема несовместима — ошибка **до** загрузки в Nexus
  (в перечне — subject, версия, направление и поле); исключения для старшей версии нет: такую схему
  Schema Registry в тот же subject всё равно не примет;
* `make avros-check` выполняет обе проверки без публикации.

| Изменение | Версия |
|---|---|
| совместимое изменение схем | следующая минорная: `1.2.0` → `1.3.0` |
| несовместимое изменение | следующая старшая: `1.x` → `2.0.0`; для Schema Registry это новый субъект/тема |
| проба до релиза | `X.Y.Z-SNAPSHOT` — в `maven-snapshots`, можно публиковать повторно |

**Релиз = коммит + тег + артефакт.** Версия без `-SNAPSHOT` собирается только из закоммиченного `avros/`
(иначе — «незакоммиченные изменения»), после публикации `avros-release` ставит на `HEAD` аннотированный тег
`avros/vX.Y.Z`; если тег уже есть — версия выпущена, нужно поднять `version`. Тег отправляется вместе
с веткой: `git push origin avros/vX.Y.Z`. `-SNAPSHOT` публикуется из рабочей папки и без тега.

История релизов хранится в git, Nexus — только хранилище артефактов. Публикацию выполняет человек: `make up`
не запускает `avros-publish`/`protos-publish` (они в профиле `publish` и вызываются только явно), поэтому на чистом
клоне и после `make clean` Nexus пуст, и до `make up` нужно опубликовать `avros` (`make avros-up` или
`make avros-release`), `protos` (`make protos-up`) и HTTP-клиенты (раздел 25, «Порядок публикации на чистом Nexus»).
До первого запуска также подготовьте TLS-пару API-оркестратора (раздел 25).
Если сервис закреплён на более старой версии, `make avros-bootstrap` проходит по тегам `avros/v*` по
возрастанию версий и каждую версию, которой нет в `maven-releases`, собирает во временном `git worktree` на её теге и
публикует — своим `build.gradle.kts`, на котором поставлен тег (параметры Schema Registry передаются, но теги,
созданные до проверки `checkRegisteredSchemas`, её не знают: это восстановление уже выпущенных версий). Скрипту
нужна работающая Schema Registry (`make registry-up` выполняется сам). Уже опубликованные версии пропускаются; тег, в
котором `version` не совпадает с именем тега, — ошибка.

После релиза `make avros-check` на той же версии сообщает «Версия … уже опубликована»: перед изменением схем поднимите
`version` в `avros/build.gradle.kts`.

#### Публикация avros и регистрация схем

Это две одноразовые задачи compose из образа `avros/Dockerfile` (порядок — раздел 10). `avros-publish` входит в
профиль `publish` и запускается только явной целью `make avros-up` (или `make avros-release` с хоста); `make up` её
не вызывает. `schema-register` выполняется при `make up` и после явной публикации — повторный запуск ничего не меняет:

1. `avros-publish` (`avros/scripts/container-publish.sh`) — публикует текущую версию в Nexus. Ждёт `nexus-init` и
   `schema-registry: service_healthy` (Kafka и Schema Registry поднимаются до публикации). Идемпотентна: версия
   уже в Nexus и схемы совпадают — ничего не делает; версия есть, а схемы другие — ошибка (выпущенную версию не
   перезаписать, поднимите `version`); версии нет — проверка совместимости (`FULL`) с последней выпущенной версией
   в Nexus и со всеми схемами в Schema Registry, сборка, публикация. Не прошла любая проверка или Schema Registry
   не отвечает — код 1, в Nexus ничего не загружено.
2. `schema-register` (`avros/scripts/container-register.sh`) — после публикации регистрирует схемы в Schema Registry.
   Режим каждого субъекта задаётся явно — `FULL_TRANSITIVE` (`SCHEMA_COMPATIBILITY`), поэтому Schema Registry
   проверяет новую схему на совместимость **со всеми** зарегистрированными версиями; несовместимая схема — ошибка
   и код 1, дальше стенд не поднимается. Субъекты (стратегия `TopicNameStrategy`): `events-value` — `DeviceEvent`;
   `devices-value` — `DeviceInfo`; `failed-events-value` — `FailedEvent` (с версии 1.4.0). Повторный запуск ничего
   не меняет.

Продюсеры обоих сервисов работают с `auto.register.schemas=false`: схему они только находят в Schema Registry, а
незарегистрированная схема — ошибка сериализации, а не молчаливая новая версия. В интеграционных тестах
автоматическая регистрация включена (на стенде её нет). Сериализация —
`KafkaAvroSerializer`/`KafkaAvroDeserializer` (Schema Registry, `specific.avro.reader=true`). Выполнить регистрацию
вручную — `make schemas-register`, публикацию — `make avros-up` (нужен `make nexus-up`).

## 7. Таблицы ClickHouse

База `iot_platform`, DDL — `infrastructure/init/clickhouse/01-schema.sh` и `02-audit.sh` (выполняются по порядку
и только на **пустом** томе).

**`device_events`** — `ReplacingMergeTree(ingested_at)`, `PARTITION BY event_date`,
`ORDER BY (device_id, event_date, timestamp_ms, event_id)`. Одно Kafka-сообщение — одна строка;
повтор того же события имеет тот же ключ сортировки и схлопывается. `event_date` вычисляется в UTC.

**`device_outbox`** — `ReplacingMergeTree(state_version)`, `ORDER BY (event_id)`. Журнал версий:
каждая смена статуса — `INSERT` новой строки с `state_version + 1`, `ALTER TABLE ... UPDATE` не используется.
Текущее состояние читается через `FINAL`. Колонки `trace_id` и `span_id` (`DEFAULT ''`) — расширение DDL задания:
спан приёма события, который продолжает публикация (раздел 16); все версии записи несут одно и то же значение.

```sql
SELECT event_id, device_id, toString(status) AS status, state_version, attempts, last_error
FROM iot_platform.device_outbox FINAL
WHERE event_id = 'evt-1';
```

| Переход | Версия | Статус | attempts |
|---|---|---|---|
| приём события | 1 | NEW | 0 |
| устройство уже опубликовано | v+1 | SENT | без изменений |
| публикация успешна | v+1 | SENT | без изменений |
| ошибка отправки | v+1 | FAILED | +1, `last_error` |

Записи с `attempts >= OUTBOX_MAX_ATTEMPTS` больше не выбираются (остаются FAILED; видны в логах и метриках).

**Данные устройства** добавлены в существующие таблицы обратно совместимыми миграциями
(`infrastructure/init/clickhouse/03-device-snapshot.sh`, `04-device-profile.sh`): только `ADD COLUMN IF NOT EXISTS`
со значениями по умолчанию, поэтому повторный запуск ничего не меняет, а строки, записанные раньше, читаются с
`DEFAULT ''`. В `device_events`: `device_snapshot` (снимок в Avro JSON), `source_system`, `payload`, а также отдельные
колонки `device_name`, `os_name`, `os_version`, `firmware_version` — для запросов без разбора JSON. В `device_outbox`:
`device_snapshot` и `device_snapshot_schema` (схема Avro, которой записан снимок). Скрипты выполняет entrypoint
образа на пустом томе и одноразовая задача `clickhouse-init` при каждом запуске стенда, поэтому на уже
инициализированный том изменения доходят без ручных команд.

```sql
SELECT event_id, device_id, device_name, os_name, os_version, firmware_version
FROM iot_platform.device_events FINAL
WHERE device_id = 'dev-1' ORDER BY timestamp_ms DESC LIMIT 5;
```

На стенде, поднятом до появления колонок трассировки, их нужно добавить один раз (данные сохраняются; записи,
принятые раньше, публикуются в отдельном трейсе, как до изменения):

```bash
docker compose -f infrastructure/docker-compose.yaml exec -T clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --database "$CLICKHOUSE_DB"' <<'SQL'
ALTER TABLE device_outbox
    ADD COLUMN IF NOT EXISTS trace_id String DEFAULT '',
    ADD COLUMN IF NOT EXISTS span_id String DEFAULT ''
SQL
```

**`device_publication_audit`** — технический аудит публикаций: `MergeTree`, `PARTITION BY toYYYYMM(occurred_at)`,
`ORDER BY (device_id, occurred_at, event_id)`, `TTL` 30 дней. Каждая попытка публикации outbox-записи — отдельная
строка: исход `outcome` (`PUBLISHED`/`SKIPPED`/`FAILED`/`ERROR`), номер попытки `attempt` (`attempts + 1`), текст
ошибки, `instance_id` экземпляра и время. Строка пишется после смены статуса в `device_outbox`; если ClickHouse её
не принял, публикация всё равно считается выполненной, в логе — «Publication audit record not written».

```sql
SELECT occurred_at, toString(outcome) AS outcome, attempt, instance_id, error
FROM iot_platform.device_publication_audit
WHERE event_id = 'evt-1'
ORDER BY occurred_at;
```

На стенде, поднятом до появления таблицы, `02-audit.sh` не выполнялся (init-скрипты работают только на пустом
томе), а healthcheck ClickHouse ждёт именно `device_publication_audit`. Создать таблицу без потери данных:

```bash
docker compose -f infrastructure/docker-compose.yaml exec clickhouse bash /docker-entrypoint-initdb.d/02-audit.sh
```

## 8. Redis-ключи

| Ключ | Тип | Назначение |
|---|---|---|
| `outbox:lease` | String | аренда публикатора: значение — случайный `ownerToken` (UUID) |
| `devices:published` | Set | `deviceId`, для которых `DeviceInfo` уже отправлен в Kafka |
| `devices:snapshot-at` | Hash | `deviceId` → время исходного события последнего опубликованного снимка (мс Unix) |
| `devices:fingerprint` | Hash | `deviceId` → отпечаток опубликованных данных устройства (SHA-256, 64 символа hex) |
| `device:cache:v1:{deviceId}` | Hash | кэш карточки устройства для device-service: `body`, `version`; TTL — `DEVICE_CACHE_TTL` (раздел 22) |
| `device:floor:v1:{deviceId}` | String | нижняя граница версии для записи в кэш: пишет device-collector-service после `COMMIT`, удаляет device-service, записав версию не ниже порога; TTL — `DEVICE_CACHE_FLOOR_TTL` (больше `DEVICE_CACHE_TTL`, ADR-0003) |

Redis работает через Sentinel (ADR-0008): адрес основного узла клиенты получают у Sentinel (`REDIS_SENTINEL_MASTER`,
`REDIS_SENTINEL_NODES`). Ключи `device:cache:v1:*` и `device:floor:v1:*` пишут device-service и device-collector-service; ключи аренды и отметки публикации — только events-collector-service.

Префиксы `device:cache:` и `device:floor:` не являются началом друг друга: `deviceId` допускает `:` (FR-004), и при прежних
`device:v1:` и `device:v1:floor:` ключ кэша устройства `floor:dev-42` совпадал с ключом порога `dev-42` — сброс кэша
`dev-42` падал с `WRONGTYPE`, старая карточка отдавалась до истечения TTL. Переход со старых ключей: `device:v1:*` больше
не читаются и истекают сами (ответы — через `DEVICE_CACHE_TTL`, пороги — через `DEVICE_CACHE_FLOOR_TTL`); при желании их
можно удалить в `make redis-cli`: `--scan --pattern 'device:v1:*'` и `DEL` (по желанию, задача T133).

* Захват: `SET outbox:lease <ownerToken> NX PX <OUTBOX_LEASE_TTL_MS>`. Не получили — итерация пропускается.
* Продление — Lua-скрипт: `PEXPIRE outbox:lease <OUTBOX_LEASE_TTL_MS>`, только если значение совпадает с токеном.
  Аренду удерживает `LeaseGuard`, он создаётся сразу после захвата, ещё до выборки:
  * фоновое продление (поток `outbox-lease-heartbeat`) каждые `OUTBOX_LEASE_TTL_MS / 3` — аренда не истекает
    во время блокирующих вызовов: выборки из ClickHouse, ожидания подтверждения Kafka, записи версии;
  * контрольные точки — синхронное продление перед каждой записью пачки, в том числе первой (сразу после
    выборки), и перед каждой записью новой версии outbox (SENT после пропуска или после send + SADD,
    FAILED после ошибки отправки).
* Не продлилась или Redis не ответил — аренда считается потерянной до конца итерации: пачка останавливается,
  новая версия outbox и аудит не пишутся, необработанные записи остаются NEW/FAILED и попадут в следующую
  итерацию нового владельца. Если Kafka уже подтвердила отправку, а аренда потеряна до записи в Redis, в Redis
  не записывается ничего, и новый владелец опубликует запись заново (доставка at-least-once).
* Освобождение (в `finally`) — фоновое продление останавливается, затем Lua-скрипт удаляет ключ, только если
  значение совпадает с токеном. Если аренда истекла и её взял другой экземпляр, старый владелец чужую аренду не удалит.
* Отметки публикации — `SADD devices:published`, `HSET devices:snapshot-at`, `HSET devices:fingerprint` — **только
  после** подтверждения отправки в Kafka и **одним Lua-скриптом** (`RedisPublishedDeviceStore.MARK_PUBLICATION_SCRIPT`):
  * скрипт сначала сверяет значение `outbox:lease` с `ownerToken`: процесс, который замер дольше TTL, после
    возобновления ничего не запишет и не затрёт состояние, сохранённое новым владельцем (результат `LEASE_LOST`,
    версия outbox не пишется);
  * время снимка и отпечаток пишутся вместе и только если сохранённое время снимка не новее записываемого:
    более старый снимок их не откатывает (результат `STALE`, публикация при этом считается завершённой);
  * пропущенный снимок (данные не изменились) двигает под той же проверкой только `devices:snapshot-at`.
* Отпечаток считает `DeviceFingerprint` (раздел 1): совпал с сохранённым — сообщение в `devices` не уходит
  (`SKIPPED`), не совпал или устройства нет — публикуются `UPDATED` или `CREATED`.
* Redis не используется для устранения повторов до создания outbox-записи.

Благодаря фоновому продлению TTL не обязан превышать время выборки или отправки: он должен быть заметно больше
периода продления плюс задержка ответа Redis (при продлении каждые TTL/3 можно пропустить одно продление). Если
аренда всё же потеряна (Redis недоступен, процесс замер дольше TTL), в логе — «Outbox lease lost: …» и
«Outbox lease lost, batch stopped» или «Outbox lease lost while processing record, batch stopped».

Ограничение: проверка аренды — не fencing. Между последней контрольной точкой и `INSERT` в ClickHouse остаётся
короткое окно в одну запись: если процесс замрёт именно в нём дольше TTL, две версии с одинаковым `state_version`
всё же возможны (`ReplacingMergeTree` оставит одну из них). Закрыть окно полностью может только fencing-токен,
который проверяет само хранилище, а условной вставки в ClickHouse нет.

## 9. Масштабирование

* **Приём** — горизонтально: реплики в одной consumer group `KAFKA_CONSUMER_GROUP` делят 3 раздела `events`
  (больше 3 активных потребителей не будет).
* **Публикация outbox** — один активный экземпляр в каждый момент (Redis-аренда). Аренда берётся на одну
  итерацию и удерживается фоновым продлением и проверками перед каждой записью, поэтому публикатор может
  меняться от итерации к итерации, но каждая запись публикуется один раз.

```bash
docker compose -f infrastructure/docker-compose.yaml up -d --scale events-collector-service=2 events-collector-service
```

* **device-collector-service** — так же: реплики в одной consumer group `DEVICE_COLLECTOR_CONSUMER_GROUP` делят 3
  раздела `devices`; запись идемпотентна, поэтому повторная доставка при перераспределении разделов безопасна.
  `docker compose -f infrastructure/docker-compose.yaml up -d --scale device-collector-service=2 device-collector-service`.

У обоих сервисов нет `container_name` и фиксированного хост-порта (диапазоны `EVENTS_COLLECTOR_PORTS` и
`DEVICE_COLLECTOR_PORTS`), Alloy находит реплики через DNS Docker (`discovery.dns`) и собирает их метрики (раздел 16), `instanceId` по умолчанию —
hostname контейнера.
У остальных контейнеров стенда имена фиксированные (`iot-kafka`, `iot-clickhouse`, …).

## 10. Запуск инфраструктуры

Нужны Docker (Compose v2) и **не меньше 8 ГБ памяти** для Docker Desktop (Settings → Resources): базовый стенд с device-service ×2, Keycloak и
failed-events-processor занимает около 5,5 ГБ, профиль `observability` добавляет около 1 ГБ, Nexus — до 0,9 ГБ. Проверено на 8,2 ГБ и 4 ядрах: стенд с профилем
observability и Nexus работает, свободно не меньше 1,9 ГБ. На 5,9 ГБ ядро виртуальной машины убивает Nexus (OOM-killer; признак — рост `RestartCount`
и `Out of memory: Killed process … (java)` в `dmesg`), а `make up` падает на `avros-publish` с `HTTP 000`; `avros-publish` ждёт Nexus до 180 с, но память это не заменяет.
Ядер хватает 4, но при старте стенда load доходит до 12 и проверки здоровья Kafka и ClickHouse могут не уложиться в 15 с (подождите 2–3 минуты); 6–7 ядер комфортнее.

```bash
cp .env.example .env          # при необходимости поменяйте пароли и порты

# базовый стенд: nexus, nexus-init, avros-publish, schema-register, kafka, kafka-init, schema-registry, clickhouse, redis,
# events-collector-service; шарды PostgreSQL и их реплики, shard-replication-init, db-migrator, shardingsphere-proxy,
# device-collector-service; keycloak, redis + redis-sentinel-1..3, redis-replica, device-service ×2 (раздел 22); minio, minio-init, failed-events-processor и backup-runner (раздел 23)
docker compose -f infrastructure/docker-compose.yaml up -d

# router-manager (раздел 24): postgres, router-manager-db-init, db-migrator-router-manager, router-manager ×2
# со стеком наблюдаемости: + mimir, grafana, loki, tempo, alloy, kafka-exporter, postgres-exporter шардов и реплик
docker compose --env-file .env -f infrastructure/docker-compose.yaml --profile observability up -d
```

То же через Makefile — он задаёт корневой `.env` и Compose-файл явно, ждёт завершения init-задач и healthchecks и печатает фактические адреса:

```bash
make up                       # базовый стенд: Nexus -> сборка -> регистрация схем -> миграции -> сервисы (контракты опубликовать заранее, раздел 25)
make nexus-up                 # только Nexus; с LOCAL_PORTS=yes — http://localhost:8091 (порт только на 127.0.0.1)
make up-obs                   # с observability
make up PROFILES=tools        # плюс Kafka UI (http://localhost:8090)
make up PROFILES="observability platform"   # плюс окружение платформы (Postgres, Camunda, postgres-exporter)
make health | make topics | make urls | make logs S=events-collector-service
make down                     # остановить (тома сохраняются)
make clean                    # остановить и удалить тома
```

Профиль `platform` — окружение платформы (Postgres, Camunda, postgres-exporter), ни одним из сервисов не
используется. Keycloak и MinIO входят в базовый стенд: без Keycloak device-service не принимает запросы, без MinIO
failed-events-processor не пишет архив ошибок. Если поднят только `observability`, таргет `postgres` (платформенный
экспортёр) в Alloy будет `down` (`no such host`) — так и должно быть: его сервис входит в `platform`.

**Порядок старта.** Каждый шаг ждёт *успешного завершения* предыдущего (`service_completed_successfully` для
одноразовых задач, `service_healthy` для постоянных сервисов), а не просто запуска контейнера:

| Шаг | Контейнер | Ждёт | Что делает |
|---|---|---|---|
| 1 | `nexus`, затем `nexus-init` | `nexus: service_healthy` | Nexus; пароль `admin`, EULA, пользователь публикации |
| 2 | `avros-publish` | `nexus-init` завершён, `schema-registry: service_healthy` | сверяет схемы со Schema Registry и публикует avros в Nexus (раздел 6) |
| 3 | `schema-register` | `avros-publish` завершён, `schema-registry: service_healthy` | регистрирует схемы, `FULL_TRANSITIVE` |
| 4 | `db-migrator` | `schema-register` завершён, оба шарда `service_healthy` | Flyway применяет миграции к каждому шарду и сверяет версии (раздел 20) |
| 5 | `shardingsphere-proxy` | `db-migrator` завершён | логическая база `devices` поверх двух шардов |
| 6 | `device-collector-service` | `kafka-init`, `schema-register` завершены; `schema-registry`, `shardingsphere-proxy` — `service_healthy` | реестр устройств |
| 6 | `events-collector-service` | `kafka-init`, `clickhouse-init`, `schema-register` завершены; `schema-registry`, `redis` — `service_healthy` | приём событий |
| 6 | `device-service` ×2 | `schema-register`, `kafka-init` завершены; `keycloak`, `redis`, `redis-sentinel-1..3`, `shardingsphere-proxy` — `service_healthy` | API устройств (раздел 22) |
| 6 | `minio`, затем `minio-init` | `minio: service_healthy` | бакеты (`failed-events` — с Object Lock), учётки, политики по префиксам, ILM (раздел 23) |
| 7 | `failed-events-processor` | `schema-register`, `kafka-init`, `minio-init` завершены; `schema-registry`, `minio` — `service_healthy` | архив ошибок: `failed-events` → объекты в MinIO (раздел 23) |
| 7 | `backup-runner` | `clickhouse-init`, `minio-init`, `kafka-init` завершены; обе реплики шардов — `service_healthy` | копии PostgreSQL и ClickHouse в MinIO по расписанию (раздел 23.6) |
| — | `redis` → `redis-replica` → `redis-sentinel-1..3`; `keycloak` | не зависят от шардов | Redis с Sentinel (ADR-0008) и Keycloak с realm `iot-platform` (импорт при старте) |

С профилем `observability` Mimir, Loki и Tempo хранят блоки, чанки и трейсы в бакетах MinIO (раздел 23.5), Mimir ждёт `minio-init`.

Параллельно: `shard-replication-init` (роли `replicator` и `exporter`, слоты репликации; ждёт оба шарда) →
реплики `postgres-shard-N-replica`. Образов с тегом `latest` нет, секретов в репозитории нет — пароли и версии
берутся из `.env` (`.env.example` — шаблон со всеми переменными).

Ошибка на любом шаге останавливает цепочку: например, если регистрация схем завершилась с ошибкой, `db-migrator` и
сервисы не стартуют. Причину показывает `make logs S=<контейнер>` (например, `S=schema-register`).

Nexus — Maven-репозиторий, в который публикуется avros (Avro-схемы и классы платформы). Он входит в базовый
стенд: `make up` сначала поднимает его (`make nexus-up`), затем собирает образы сервисов и запускает стенд.
`make up` не публикует контракты: задачи `avros-publish` и `protos-publish` живут в профиле `publish` и запускаются
только явно (`make avros-up`, `make protos-up`; `make avros-release` — с хоста), поэтому до первого `make up` на
чистом Nexus опубликуйте `avros`, `protos` и HTTP-клиентов (раздел 25, «Порядок публикации на чистом Nexus»).
Одноразовый `nexus-init` (`infrastructure/init/nexus/init-nexus.sh`) после `nexus: healthy`:

* заменяет сгенерированный пароль `admin` на `NEXUS_ADMIN_PASSWORD`;
* принимает EULA Community Edition — только если в `.env` стоит `NEXUS_ACCEPT_EULA=true`. Без этого Nexus отвечает
  403 на любую загрузку и скачивание, поэтому `nexus-init` завершается с кодом 1, а `make nexus-up` и `make up` — с ошибкой и его логом.
  Условия: https://links.sonatype.com/products/nxrm/ce-eula — прочитайте и примите решение сами;
* включает анонимное чтение: контракты не секретны, сервисы скачивают их без пароля;
* создаёт роль `contracts-publisher` (запись только в `maven-releases` и `maven-snapshots`) и пользователя
  `NEXUS_PUBLISH_USER`; при каждом запуске синхронизирует его пароль с `.env`.

`maven-releases` не даёт перезаписать выпущенную версию (повторная загрузка — 409). `maven-public` объединяет
`maven-releases`, `maven-snapshots` и прокси Maven Central. Релиз avros с тегом с хоста — `make avros-release LOCAL_PORTS=yes`
(раздел 6).

## 11. Запуск сервиса из IDE

1. Поднять стенд без сервиса (Nexus нужен для загрузки avros при сборке):
   `make nexus-up && make avros-up` (публикует текущую версию avros), затем
   `docker compose -f infrastructure/docker-compose.yaml up -d kafka kafka-init schema-registry clickhouse redis`
   и `make schemas-register` (продюсеры работают с `auto.register.schemas=false` — схемы должны быть в Schema Registry),
   (или остановить контейнер сервиса: `docker compose -f infrastructure/docker-compose.yaml stop events-collector-service`).
2. Main class: `com.github.gluhov.iotplatform.eventscollector.EventsCollectorApplication`, профиль `local`
   (добавьте `text`, чтобы видеть обычный текстовый лог вместо JSON). SDK модуля — JDK 25.
3. Переменные окружения — из `.env` (Run Configuration → Environment variables → путь к `.env`;
   в старых версиях IntelliJ IDEA — плагин EnvFile). Адреса по умолчанию для `local` заданы
   в `application-local.yaml`, пароли берутся только из окружения.

Из терминала (из корня репозитория):

```bash
set -a; source .env; set +a
SPRING_PROFILES_ACTIVE=local ./gradlew :services:events-collector-service:bootRun
```

device-collector-service из IDE: main class `com.github.gluhov.iotplatform.devicecollector.DeviceCollectorApplication`,
профиль `local` (порт 8095, Proxy — `localhost:${SHARDING_PROXY_PORT}`, по умолчанию 3307); нужен поднятый стенд
(`make up`) без контейнера `device-collector-service` (`docker compose -f infrastructure/docker-compose.yaml stop
device-collector-service`), переменные — из `.env`:
`SPRING_PROFILES_ACTIVE=local ./gradlew :services:device-collector-service:bootRun`.

## 12. Запуск через Docker Compose

Сервисы входят в базовый профиль; events-collector-service собирается из
`services/events-collector-service/Dockerfile`, device-collector-service — из `services/device-collector-service/Dockerfile`,
failed-events-processor — из `services/failed-events-processor/Dockerfile` (контекст — корень репозитория). Gradle внутри сборки берёт avros из Nexus хоста: compose передаёт
аргумент `NEXUS_URL=http://host.docker.internal:${NEXUS_PORT}` и `extra_hosts: host.docker.internal:host-gateway`
(внутри сборки `localhost` — сам контейнер сборки). Поэтому перед сборкой образа Nexus должен быть поднят и
содержать нужную версию avros: опубликуйте её заранее (`make avros-up`, раздел 25) — `make up` контракты не публикует.
Пересобрать после изменений кода:

```bash
docker compose -f infrastructure/docker-compose.yaml up -d --build events-collector-service device-collector-service failed-events-processor
```

В контейнере активен профиль `docker`, адреса зависимостей — внутренние (`kafka:9092`, `clickhouse:8123`,
`redis:6379`, у device-collector-service — `shardingsphere-proxy:3307`), healthcheck — `/actuator/health`.

## 13. Быстрая проверка стенда

```bash
services/events-collector-service/scripts/check-local.sh     # или make check-local
./gradlew :services:events-collector-service:checkLocal      # то же через gradle (группа verification)
```

Скрипт отправляет один `DeviceEvent` (уникальные `eventId` и `deviceId`, ключ `deviceId`) и проверяет:
сервис healthy → строка в `device_events` → запись в `device_outbox` → статус `SENT` → аудит `PUBLISHED` →
`DeviceInfo` в теме `devices` → `/actuator/health` = `UP`. Код выхода 0 — «All checks passed»; иначе печатается
упавший шаг.
Это быстрая проверка поднятого стенда, а не замена интеграционным тестам.

Остальные проверки поднятого стенда: `make dcs-quick-check` (раздел 19.8), `make ds-quick-check` (раздел 22),
`make fep-quick-check` (ошибки доходят до объектов в MinIO), `make minio-check` (права учёток, ILM, Object Lock и запрет удаления), `make failed-replay-test` (возврат объекта в тему),
`make obs-check` (источники и запросы Grafana, объекты Mimir, Loki и Tempo в MinIO) и `make backup-check` (удаляет данные
шардов и ClickHouse проекта и восстанавливает их из MinIO) — раздел 23.

Корневой `.env` скрипт передаёт Compose явно (`--env-file`, как и Makefile), поэтому он одинаково работает
напрямую из любого каталога, через `make check-local` и через Gradle (задача запускает его из каталога сервиса)
и не зависит от симлинка `infrastructure/.env` — на Windows без поддержки симлинков на его месте оказывается
текстовый файл. Без `--env-file` Compose подставил бы пустые значения переменных и завершился бы с ошибкой
конфигурации. Если корневого `.env` нет, скрипт сразу сообщает об этом.

## 14. Модульные тесты

```bash
./gradlew :services:events-collector-service:test     # или make test; Docker не нужен
./gradlew :services:device-collector-service:test     # или make dcs-test
./gradlew :services:device-service:test                # или make ds-test
./gradlew :services:db-migrator:test
```

events-collector-service — 149 тестов, device-collector-service — 158 (раздел 19.8), failed-events-processor — 63 (раздел 23.9), device-service — 100 (раздел 22), db-migrator — отдельные unit-тесты (по отчёту сборки). Числа — из отчётов сборки последнего прогона.
Сообщения журнала проверяются через `support/LogCapture` (Logback `ListAppender` со снимком MDC на момент записи).
Ключевые сценарии events-collector-service:

* `EventIngestionScenarioTest` — корректное событие, пустые `eventId`/`deviceId`, некорректный `timestampMs`,
  ошибки записи в `device_events` и `device_outbox`: проверяется, вызван ли `ack.acknowledge()`; спан приёма
  сохраняется в outbox-записи;
* `OutboxPublishingServiceTest` — новое устройство (порядок send → SADD → SENT), уже опубликованное,
  ошибка Kafka (FAILED, attempts + 1), аренда не получена, освобождение аренды при ошибке,
  продление аренды перед каждой записью (в том числе первой) и перед каждой записью версии; потеря аренды после
  выборки, посреди пачки, во время отправки, после ошибки Kafka и при ошибке Redis — пачка останавливается, версия
  и аудит не пишутся; отправка внутри трейса приёма, запись аудита (`PUBLISHED` с номером попытки, `SKIPPED`,
  `FAILED` с ошибкой) и публикация при недоступном аудите; ошибка Redis при обработке записи — в сообщении
  «Outbox record not processed» есть `eventId`, `deviceId`, `traceId` приёма, `status`, `errorClass`, `errorMessage`,
  аудит `ERROR` записан в том же MDC и трейсе;
* `LeaseGuardTest` — фоновое продление на настоящем планировщике с коротким TTL, обнаружение чужой аренды
  (дальше Redis не вызывается), ошибка Redis — потеря аренды, `close()` останавливает продление;
* `OutboxRecordTest` — версии записи: повторная доставка, обрезка ошибки, перенос контекста трассировки;
* `RedisLeaseServiceTest` — освобождение и продление аренды владельцем, попытка освободить или продлить чужую аренду;
* `KafkaErrorClassifierTest`, `KafkaConfigTest` — таймаут и ответ 5xx Schema Registry — временные (повтор без
  ограничения), не Avro и неизвестная схема — «ядовитые» (сразу `failed-events`), ошибка записи в ClickHouse —
  `EVENTS_MAX_ATTEMPTS` попыток с растущей паузой (по умолчанию 1 с и 2 с), затем `failed-events`; публикация в
  `failed-events` недоступна — смещение не подтверждается;
* `FailedEventRecovererTest` — код и тип ошибки, `attempts`, исходные байты `key` и `value` из заголовков `x-raw-*`,
  `traceId` из текущего спана или `traceparent`, ошибка публикации — исключение и ни одной метрики;
  `FailedEventRecovererConfigTest` — у продюсера `failed-events` включено наблюдение, в запись попадает `traceparent`;
* `DeviceFingerprintTest` — отпечаток не зависит от `lastSeenAtMs` и показаний сенсоров, меняется при изменении
  имени, ОС или прошивки; `OutboxPublishingServiceTest` — те же данные: публикации нет (`SKIPPED`), изменились:
  `UPDATED`, новое устройство: `CREATED`, сбой отправки: отпечаток не меняется;
* `ContractCompatibilityTest` — сообщение предыдущей версии читается новой схемой и наоборот (оба направления);
* `MetricsFacadeTest` — имена метрик в формате Prometheus;
* `ArchitectureTest` (ArchUnit, 9 правил) — слои и направления зависимостей: домен без Kafka, JDBC и Redis,
  адаптеры вызывают домен только через `port.in`, `@KafkaListener` и `@Scheduled` — только во входных адаптерах,
  порты `out` реализуют выходные адаптеры, между пакетами нет циклов.

## 15. Интеграционные тесты

```bash
./gradlew :services:events-collector-service:integrationTest   # или make integration-test; нужен запущенный Docker
./gradlew :services:events-collector-service:check             # все тесты + порог покрытия 70 % (make coverage)
./gradlew :services:device-collector-service:integrationTest   # или make dcs-it (раздел 19.8)
./gradlew :services:device-collector-service:check             # порог покрытия 70 % (make dcs-coverage)
./gradlew :services:device-service:integrationTest              # или make ds-it (Testcontainers, 49 тестов)
```

Классы `It*Test` events-collector-service (38 тестов). Kafka, Schema Registry, ClickHouse и Redis поднимаются Testcontainers
(`config/*TestContainerConfig`, базовый класс `it/AbstractItTest`), заранее запущенный compose не нужен.
Используются те же `infrastructure/init/clickhouse/01-schema.sh` и `infrastructure/init/kafka/init-topics.sh`,
что и на стенде.

* `ItEventsCollectorTest` — приём события; публикация outbox и пропуск повторной публикации; повторная доставка
  того же `eventId`; ошибка публикации, повторная попытка и остановка после `OUTBOX_MAX_ATTEMPTS`; строки аудита
  каждой попытки (исход, номер попытки, `instance_id`); `DeviceInfo` уходит в трейсе приёма (`traceId` из
  `traceparent` совпадает с `trace_id` в outbox); аренда истекает во время `findPending` и её берёт другой
  экземпляр — ничего не отправлено, новой версии outbox и аудита нет, аренда нового владельца не тронута;
  ошибка Redis при публикации — в сообщении «Outbox record not processed» есть `eventId`, `deviceId` и `traceId`
  приёма (совпадает с `trace_id` в outbox), в аудите — `ERROR`;
* `ItKafkaErrorHandlingTest` — ошибки приёма на отдельной теме с одним разделом и своей consumer group, после
  каждой проверяется committed offset: однократный таймаут Schema Registry (`SocketTimeoutException`) — сообщение
  повторено и сохранено, offset подтверждён после обоих сообщений; не-Avro сообщение — в `failed-events` с исходными
  байтами, его offset подтверждён сразу после публикации; невалидное событие — в `failed-events` с исходными байтами;
  ошибка записи в ClickHouse — `EVENTS_MAX_ATTEMPTS` попыток, затем `failed-events`, offset подтверждён (лаг группы 0);
  `failed-events` недоступна — offset не подтверждён; следующее корректное сообщение всякий раз обработано;
* `ItFailedEventToObjectTest` — путь «до объекта в MinIO»: сборщик публикует `FailedEvent`, процессор (второй контекст Spring
  той же JVM) пишет объект в MinIO (Testcontainers, Object Lock и версии, как на стенде): невалидное событие, исчерпанные
  попытки, нечитаемые байты, повторная публикация;
* `ItRedisLeaseServiceTest` — захват, освобождение владельцем, попытка удалить чужую аренду, истечение TTL,
  продление своей аренды, отказ продлить чужую или истёкшую; `LeaseGuard` удерживает аренду дольше TTL и замечает,
  что её взял другой экземпляр.

Покрытие строк (JaCoCo, unit + integration): порог 70 % у events-collector-service, device-collector-service,
failed-events-processor и device-service (`check` падает ниже порога); на последнем прогоне `check` — 97,6 %, 96,6 % и
97,3 % (events-collector-service, device-collector-service, failed-events-processor); отчёт —
`services/<сервис>/build/reports/jacoco/test/html/index.html`.
Avro-классы приходят из `avros` и в отчёт не входят; код Lombok исключён из отчёта.

## 16. Наблюдаемость

| Что | Где |
|---|---|
| Health | http://localhost:&lt;порт&gt;/actuator/health |
| Метрики | http://localhost:&lt;порт&gt;/actuator/prometheus (формат Prometheus; собирает Alloy, хранит Mimir) |
| Grafana | http://localhost:3000 → папка «IoT Platform»: «events-collector-service», «device-collector-service», «device-service», «failed-events-processor», «MinIO», «Proxy и шарды реестра устройств», «Kafka», «PostgreSQL» (платформенный) |
| Метрики (Mimir) | Prometheus больше нет (ADR-0016): метрики пишет Alloy в Mimir, данные хранятся в бакете `mimir-blocks`; запросы PromQL — Grafana → Explore → источник «Prometheus» (имя оставлено ради дашбордов, это Mimir). Jobs: сервисы, `shardingsphere-proxy`, `postgres-shards` (шарды и их реплики), `kafka`, `minio`, `keycloak`, компоненты наблюдаемости; проверка — `make obs-check` |
| Alloy | http://localhost:12345 (`ALLOY_PORT`) → Graph / компоненты `prometheus.scrape.*`: состояние сбора метрик сервисов и экспортёров (по экземплярам: health и последняя ошибка); `otelcol.*` — трейсы, `loki.*` — логи. Ряд `up{job=…}` сервисов (в том числе `failed-events-processor`) формирует Alloy; страница Targets, как у Prometheus, не нужна |
| Loki | Grafana → Explore → Loki: `{service="failed-events-processor"} \| json`, `{service="events-collector-service"} \| json`, `{service="device-collector-service", shard="shard_0"} \| json` |
| Tempo | Grafana → Explore → Tempo: `{name="events process"}` (приём), `{name="publish devices"}` (публикация), `{name="devices process"}` (device-collector-service), `{name="s3.put-object"}` (запись ошибки в MinIO) |
| Kafka UI | http://localhost:8090 (профиль `tools`): темы, сообщения Avro как JSON, лаг consumer group, схемы |

Порт сервиса на хосте Docker выбирает из диапазона `EVENTS_COLLECTOR_PORTS` (по умолчанию 8085–8087) и
`DEVICE_COLLECTOR_PORTS` (по умолчанию 8095–8097); диапазон нужен для `--scale`. Фактический порт: `make urls` или
`docker compose -f infrastructure/docker-compose.yaml port events-collector-service 8080` (для device-collector-service —
`port device-collector-service 8080`).

У events-collector-service наружу открыты только `/actuator/health`, `/actuator/metrics`, `/actuator/prometheus`;
бизнесовых REST-точек нет. У device-collector-service те же технические точки и одна бизнесовая:
`GET /api/v1/devices/{deviceId}` (раздел 21).

**Метрики:** `events_processed_total`, `events_persist_fail_total`, `outbox_candidate_created_total`,
`outbox_publish_success_total`, `outbox_publish_fail_total`, `outbox_publish_skipped_total`,
`outbox_pending_count`, а также стандартные JVM, HikariCP и `spring_kafka_listener_seconds`.

> **Про `outbox_candidate_created_total`.** Spring Boot 4 использует Prometheus Java client 1.x, который
> запрещает имена метрик с суффиксом `_created` (он зарезервирован в OpenMetrics под время создания
> счётчика). Поэтому `/actuator/prometheus` отдаёт этот счётчик как `outbox_candidate_total`, а требуемое
> имя `outbox_candidate_created_total` восстанавливает правило `prometheus.relabel` в
> `infrastructure/config/alloy/config.alloy`. В Mimir и Grafana метрика называется так, как
> требует задание. Остальные шесть имён совпадают уже в `/actuator/prometheus` (проверяет `MetricsFacadeTest`).

**Путь метрик сервисов платформы (ADR-0012).** events-collector-service, device-collector-service и device-service (все
экземпляры) собирает Alloy: находит экземпляры через DNS Docker, опрашивает `/actuator/prometheus` каждые 5 с и передаёт
метрики в Mimir по remote write (с версии ADR-0016 Prometheus заменён Mimir). Метки прежние: `job` — имя сервиса,
`instance` — адрес экземпляра; запросы панелей не менялись. Экспортёры, Proxy, Keycloak, MinIO и компоненты наблюдаемости
Alloy тоже опрашивает сам (`prometheus.scrape.*` в `config.alloy`). Alloy остановлен — пропадают метрики
всех сервисов, логи и трассы; новых переменных нет (`DEVICE_SERVICE_MANAGEMENT_PORT` и `ALLOY_PORT` уже были; первая теперь
передаётся и Alloy).

**Метрики device-collector-service** (`/actuator/prometheus`, job `device-collector-service`): сообщения —
`devices_messages_received_total`, `devices_messages_processed_total` (метка `outcome`: применено, устаревшее),
`devices_messages_duplicate_total`, `devices_messages_failed_total` (метка `reason`: `deserialization`, `invalid`, `storage`, `error`);
`failed_events_published_total` (метки `error_code`, `error_type`);
время обработки `devices_processing_seconds_*`; запись в шард — `devices_db_write_seconds_*` и транзакции с меткой
`shard`; ошибки — `devices_processing_errors_total`, `devices_shard_route_fail_total`; а также стандартные JVM,
HikariCP (`sharding-proxy`) и лаг consumer group из kafka-exporter.

**Метрики device-service** (job `device-service`, сбор — `infrastructure/config/alloy/config.alloy`, дашборд «IoT Platform — device-service» — `infrastructure/config/grafana/dashboards/device-service.json`):
Alloy забирает management-порт 8081 внутри сети Compose (`DEVICE_SERVICE_MANAGEMENT_PORT`, передаётся в Alloy через `sys.env`); порт на хост не публикуется,
а основной порт не отдаёт `/actuator` (раздел 22.1). Метрики: `device_commands_*` (команды: принято, отклонено, время публикации в Kafka)
и `device_cache_*` (исходы чтения, доля попаданий), HTTP-метрики Spring; в метках нет `deviceId`.

**Метрики ShardingSphere-Proxy** — агент метрик входит в образ Proxy 5.5.3 и включается переменной
`PROXY_AGENT_ENABLED=true` (параметр запуска `-g`, конфигурация — `infrastructure/config/shardingsphere-agent/agent.yaml`);
Alloy забирает `shardingsphere-proxy:9090` (job `shardingsphere-proxy`): `proxy_current_connections`,
`proxy_requests_total`, `proxy_transactions_total` (метка `type`), `proxy_execute_latency_millis_*`, `proxy_state`,
`routed_sql_total` и `routed_result_total` (маршрутизация по шардам), JVM.

**Метрики шардов и реплик PostgreSQL** — по экспортёру `postgres-exporter` (v0.20.1) на каждый шард и каждую
реплику (контейнеры `postgres-exporter-shard-N` и `postgres-exporter-shard-N-replica`, job `postgres-shards`, метка
`instance`). Подключаются ролью `exporter` (членство в `pg_monitor`, пароль `SHARD_EXPORTER_PASSWORD`; роль не видит
данные таблиц, её создаёт `shard-replication-init`). Репликация: `pg_replication_is_replica`,
`pg_replication_lag_seconds` (отставание реплики), `pg_stat_replication_pg_wal_lsn_diff` (отставание по WAL),
`pg_replication_slots_*` (активность слота и запас WAL до лимита `max_slot_wal_keep_size`), `pg_up`.
Дашборд «Proxy и шарды реестра устройств» (`device-shards`) собирает Proxy, шарды и реплики на одном экране;
«Kafka» — метрики брокера и лаг групп из kafka-exporter.

**Логи** всех компонентов стенда — JSON (формат logstash) или текст в stdout, Alloy отправляет их в Loki
(по контейнеру: `{container="iot-shardingsphere-proxy"}` и т. д.). Поля логов сервисов: `service`, `instanceId`,
`traceId`, `spanId`, `eventId`, `deviceId`, `topic`, `partition`, `offset`, `status`, `errorClass`,
`errorMessage`; у device-collector-service ещё `shard` (база шарда: `shard_0`/`shard_1`; в Loki это метка —
значений всего два), `eventType`, `status` (`APPLIED`, `STALE`, `IGNORED`, `DUPLICATE` — исход обработки; `FAILED_EVENT` — `FailedEvent` опубликован в `failed-events`). Значения `status`: `PROCESSED`, `REJECTED`, `FAILED` (приём), `PUBLISHED`, `SKIPPED`,
`FAILED`, `ERROR` (публикация). В Loki `level` — метка, `trace_id`/`event_id`/`device_id` — structured
metadata (не метки, чтобы не раздувать индекс). Секреты и строки подключения в логи не пишутся.
Публикатор пишет сообщения об обработке outbox-записи, в том числе об ошибке «Outbox record not processed»
(`status=ERROR`), и строку аудита внутри MDC и трейса её события: в сообщении есть `eventId`, `deviceId` и `traceId`
приёма, поэтому по журналу находится и сама запись outbox, и трейс её приёма в Tempo.
В Grafana поле `traceId` в строке лога — ссылка на трейс в Tempo.

**Метрики failed-events-processor** (job `failed-events-processor`): `failed_events_archived_total` (метки `source_service`,
`error_code`, `outcome`: записан или повтор), `failed_events_archive_errors_total` (метка `reason`), время записи —
`s3_put_object_seconds_*` (Observation `s3.put-object`, тег `bucket`), лаг группы `failed-events-processor` — из
kafka-exporter. Дашборд «IoT Platform — failed-events-processor» (`failed-events-processor.json`) и «IoT Platform — MinIO»
(`minio.json`: объём и число объектов по бакетам из метрик MinIO v3, запросы S3, ошибки 4xx и 5xx).

**Трассировки** — Micrometer Tracing + OpenTelemetry, OTLP HTTP → Alloy (`:4320`) → Tempo, выборка 100 %.

* Сквозной трейс события (приём и публикация): `events process` → `validate` → `insert device_events` →
  `insert device_outbox`, а после итерации публикатора там же `outbox publish` (дочерний спан `events process`) →
  `redis devices:published check` → `publish devices` → `devices send` (спан Kafka-продюсера) →
  `redis devices:published add` → `redis outbox:lease extend` → `append SENT version`.
* **Один traceId от события до объекта в MinIO.** Ошибку приёма сборщик публикует в `failed-events` с заголовком
  `traceparent` (спан `failed-events send`), failed-events-processor продолжает трейс: `events process` → `validate` →
  `failed-events send` → `failed-events process` → `s3.put-object`; `traceId` совпадает с полем `traceId` объекта и с логами
  обоих сервисов в Loki (снимок — `docs/screenshots/tempo-trace-failed-events.png`).
* Пропуск публикации — в трейсе своего события: `outbox publish` → `redis devices:published check` →
  `redis outbox:lease extend` → `append SENT version`.
* Трейс итерации публикатора: `task outboxPublisherJob.run` → `outbox batch` — выборка и контрольные продления
  аренды перед каждой записью; обработка записей уходит в трейсы их событий. Фоновое продление спанов не создаёт.
* **Один traceId от события до PostgreSQL.** `DeviceInfo` уходит в `devices` с заголовком `traceparent` (спан
  `devices send`), device-collector-service продолжает этот трейс: `devices process` → `validate` → `transaction` →
  `select device for update` → `insert processed_device_events` → `insert devices` (или `update devices: snapshot`).
  В Tempo это один трейс из спанов обоих сервисов: найти его можно по `traceId` из лога любого из них
  (в Grafana поле `traceId` в строке лога — ссылка на трейс). Прохождение до шарда видно и по метрике, и по метке
  `shard` в логе device-collector-service.

Запросы к `/actuator/*` и спаны команд Redis (Lettuce) не трассируются (`ObservationConfig`), чтобы в Tempo
оставались только пути приёма и публикации. Шаги с Redis видны через собственные спаны сервиса.

Публикация выполняется позже и в другом потоке, поэтому контекст трассировки переносится через саму outbox-запись:
при приёме `EventIngestionService` сохраняет `trace_id`/`span_id` текущего спана в `device_outbox`, при публикации
`OutboxPublishingService` делает спан `outbox publish` дочерним к нему (`TraceContextCarrier`, реализация —
`support/MicrometerTraceContextCarrier`). Связь задаёт контекст W3C, а не поиск по `eventId`. Заголовок `traceparent`
сообщения `DeviceInfo` содержит тот же `traceId`, поэтому потребители `devices` продолжают этот трейс, а если источник
событий присылает `traceparent` в `events`, трейс начинается ещё у него. Без профиля `observability` трейсы
не доставляются (Alloy не запущен): OpenTelemetry-экспортёр периодически пишет в лог ошибку
`Failed to export spans ... UnknownHostException: alloy` — на работу сервиса это не влияет.

**Снимки экрана** (раздел 22 задания) — `docs/screenshots/`:

| Файл | Что |
|---|---|
| `grafana-dashboard.png` | дашборд сервиса с метриками |
| `grafana-events-collector.png` | дашборд events-collector-service: RED/USE, приём событий, запись в ClickHouse, outbox, лаг consumer group, failed-events и логи |
| `tempo-trace-end-to-end.png` | сквозной трейс успешного пути events-collector-service: приём (`events process`) и публикация (`outbox publish` — дочерний спан) в одном трейсе |
| `tempo-trace-skip.png` | пропуск публикации для уже опубликованного устройства — в трейсе своего события: `outbox publish` → `redis devices:published check` → `redis outbox:lease extend` → `append SENT version` → `append audit record`, без отправки в Kafka |

Снимки экрана реестра устройств (задание: «панели Grafana с метриками и одной сквозной трассой»):

| Файл | Что |
|---|---|
| `grafana-device-collector.png` | дашборд device-collector-service при нагрузке: сообщения, повторы, лаг, запись по шардам |
| `grafana-proxy-shards.png` | дашборд «Proxy и шарды реестра устройств»: Proxy, маршрутизация по шардам, шарды и реплики, отставание реплик |
| `grafana-kafka.png` | дашборд «Kafka»: темы и лаг consumer group |
| `tempo-trace-events-to-postgres.png` | сквозной трейс одного события: `events process` … `devices send` (events-collector-service) → `devices process` … `insert devices` (device-collector-service) |

Снимки экрана device-service:

| Файл | Что |
|---|---|
| `grafana-device-service.png` | дашборд device-service: запросы по статусам, отказы 401/403/5xx, задержки p95/p99, команды по операциям, публикация в Kafka, исходы кэша и доля попаданий |
| `grafana-device-collector-operations.png` | дашборд device-collector-service с командами администратора: добавлены исход `ignored` и сброс кэша устройства |
| `tempo-trace-device-service.png` | сквозной трейс одного PUT: `http put /api/v1/devices/{deviceId}` и проверка токена (device-service) → `devices send` → `devices process`, `select device for update`, `insert processed_device_events`, `update devices: command`, `evalsha` сброса кэша (device-collector-service) |

Снимки экрана обработки ошибок и архива в MinIO (снято на стенде при идущем потоке ошибок: нечитаемые сообщения в `events`, невалидные события и `DeviceInfo`):

| Файл | Что |
|---|---|
| `grafana-failed-events-processor.png` | дашборд failed-events-processor: экземпляры, записано в архив, поток по сервису-источнику и коду ошибки, исходы записи, задержка `s3.put-object`, отставание группы, логи |
| `grafana-events-collector-failed-events.png` | дашборд events-collector-service: сводка, приём событий, `failed-events` по коду и типу ошибки, логи |
| `grafana-device-collector-failed-events.png` | дашборд device-collector-service: `failed-events` по коду и типу ошибки |
| `tempo-trace-failed-events.png` | сквозной трейс ошибки: `events process` → `validate` → `failed-events send` (events-collector-service) → `failed-events process` → `s3.put-object` (failed-events-processor) |
| `grafana-minio.png` | дашборд MinIO: объём и число объектов по бакетам, запросы S3, ошибки 4xx и 5xx |
| `loki-failed-events-processor-logs.png` | логи процессора в Loki: `{service="failed-events-processor"} \| json` |
| `minio-bucket-failed-events.png` | бакет `failed-events` в консоли MinIO: объект `2026/11/25/failed-events-1-0.json`, метаданные `error-code`, `source-service`, `source-topic`, `trace-id`, режим Governance до `2027-05-24` |
| `minio-bucket-mimir-blocks.png`, `minio-bucket-loki-chunks.png`, `minio-bucket-tempo-traces.png` | бакеты данных наблюдаемости в консоли MinIO: блоки Mimir, чанки Loki, трассы Tempo |
| `minio-bucket-backups-postgres.png`, `minio-bucket-backups-clickhouse.png` | бакет `backups`: копия шардов PostgreSQL (`shard_N.dump`, `manifest.txt`) и копия ClickHouse |
| `failed-events-object-example.json` | пример объекта ошибки `schemaVersion: 2` из бакета `failed-events` (`2026/11/27/failed-events-0-4.json`, стенд, `make fep-quick-check`): все поля `FailedEvent`, байты `key` и `value` в base64, `headers` массивом, блок `archive` |

Снимать при идущей нагрузке (например, несколько раз `make check-local`), иначе панели без трафика пусты.

## 17. Диаграммы

* `diagrams/context.mmd` и `diagrams/containers.mmd` — контекст и контейнеры платформы: приём событий и реестр
  устройств, Nexus, ShardingSphere-Proxy, шарды PostgreSQL и реплики, db-migrator, тема `failed-events`, failed-events-processor,
  MinIO, копии баз, наблюдаемость (Mimir, Loki, Tempo, Grafana, Alloy);
* events-collector-service (приём событий):
  * `diagrams/component-events-collector.mmd` — компоненты сервиса, Kafka, ClickHouse, Redis, наблюдаемость;
  * `diagrams/sequence-ingest.mmd` — приём события (снимок устройства, повторы, `FailedEvent` с исходными байтами; публикация в
    `failed-events` недоступна — смещение не подтверждается);
  * `diagrams/sequence-outbox-publish.mmd` — публикация outbox: `DeviceInfo` с `CREATED` / `UPDATED` / `DELETED`;
* device-collector-service (реестр устройств):
  * `diagrams/component-device-collector.mmd` — компоненты сервиса, Proxy, шарды, db-migrator;
  * `diagrams/dcs-success-sequence.mmd` — новое событие устройства;
  * `diagrams/dcs-duplicate-sequence.mmd` — повторная доставка и устаревшее событие;
  * `diagrams/dcs-error-sequence.mmd` — невалидное сообщение, недоступный шард, `failed-events`;
  * `diagrams/dcs-operations-sequence.mmd` — команды CREATE / UPDATE / DELETE и события роутера (ADR-0005);
  * PNG последовательностей — `diagrams/dcs-*.png` (рендер mermaid-cli);
* failed-events-processor (раздел 23):
  * `diagrams/component-failed-events-processor.mmd` — компоненты процессора, `failed-events`, MinIO, наблюдаемость;
  * `diagrams/fep-error-to-minio-sequence.mmd` — ошибка → `FailedEvent` → объект в MinIO (читаемая и нечитаемая запись,
    недоступные `failed-events`, Schema Registry и MinIO);
* device-service (раздел 22): `diagrams/component-device-service.mmd`, `diagrams/ds-read-sequence.mmd`,
  `diagrams/ds-write-sequence.mmd`, `diagrams/ds-cache-consistency-sequence.mmd`; PNG рядом с каждым `.mmd`;
* router-manager (раздел 24): `diagrams/component-router-manager.mmd`, `diagrams/rm-create-command-sequence.mmd`,
  `diagrams/rm-poll-empty-sequence.mmd`, `diagrams/rm-poll-command-sequence.mmd`, `diagrams/rm-watch-commands-sequence.mmd`, `diagrams/rm-stuck-command-sequence.mmd`;
  контекст и контейнеры (выше) дополнены router-manager и эмулятором роутеров.

GitHub показывает `.mmd` сразу; в IntelliJ IDEA — плагин Mermaid; также можно вставить на https://mermaid.live.

## 18. Типовые проблемы

| Проблема | Что проверить |
|---|---|
| Schema Registry недоступен | `make health`; `curl localhost:8081/subjects`; у сервиса `SCHEMA_REGISTRY_URL` должен указывать на `http://schema-registry:8081` внутри сети compose и на `http://localhost:8081` из IDE; SR стартует после `kafka: healthy` |
| `nexus-init` завершился с кодом 1 | `make logs S=nexus-init`. «работает только после принятия EULA» — решение о `NEXUS_ACCEPT_EULA=true` в `.env` за вами; «NEXUS_ADMIN_PASSWORD из .env не подходит» — пароль `admin` уже сменён при первом запуске, верните прежнее значение в `.env` или удалите том `nexus-data` (артефакты Nexus будут потеряны) |
| сборка: `Could not resolve com.github.gluhov.iotplatform:avros` | Nexus не поднят или в нём нет версии: для сборки с хоста — `make nexus-up LOCAL_PORTS=yes && make avros-up LOCAL_PORTS=yes` (для старой версии — `make avros-bootstrap LOCAL_PORTS=yes`); другой порт Nexus — `-PnexusUrl=http://localhost:<NEXUS_PORT>`. В `docker build` — `Connection refused` к `host.docker.internal`: Nexus не поднят на хосте или сборка запущена без `extra_hosts` (собирайте через compose или `--add-host host.docker.internal:host-gateway`) |
| `make avros-release` / `avros-check` с ошибкой | «Nexus не готов к записи (HTTP 000)» или «Nexus недоступен» — `make nexus-up LOCAL_PORTS=yes`, `make health` (хостовая проверка идёт на localhost; без `LOCAL_PORTS=yes` порт не опубликован); «незакоммиченные изменения» — релиз собирается только из коммита, закоммитьте `avros/` (или используйте `-SNAPSHOT`); «тег … уже есть» — версия выпущена, поднимите `version`; «в теге … version = …» — тег поставлен не на тот коммит, перенесите его (`git tag -d`, затем `git tag -a`); «Версия … уже опубликована» — поднимите `version` в `avros/build.gradle.kts`; «должна быть больше последней выпущенной» — версия ниже релиза; «Схемы несовместимы» — в перечне запись, направление (`BACKWARD`/`FORWARD`) и поле: добавьте `default` или поднимите старшую версию; «Схемы несовместимы с зарегистрированными в Schema Registry» — то же для subject и версии в Schema Registry (проверка перед загрузкой в Nexus: ничего не опубликовано), посмотреть зарегистрированное — `make schemas`; «Schema Registry недоступна» / «Не задан -PschemaRegistryUrl» — `make registry-up LOCAL_PORTS=yes`, прямой `./gradlew :avros:publish` без `-PschemaRegistryUrl`/`-PschemaSubjects` не работает; `401 Unauthorized` при PUT — пароль публикатора в Nexus не совпадает с `.env`, перезапустите `nexus-init` (`make nexus-up`) |
| Kafka-темы не создались | `docker compose -f infrastructure/docker-compose.yaml logs kafka-init` (код выхода — `make health`); скрипт `infrastructure/init/kafka/init-topics.sh` должен быть исполняемым; `make topics` — есть ли `events`/`devices`/`failed-events` и `cleanup.policy`. `--if-not-exists` не меняет настройки существующей темы. Для `devices` политику `delete` и `retention.ms` `kafka-init` выставляет при каждом запуске; остальные настройки — `kafka-configs.sh --alter` или `make kafka-reset` (удалит данные Kafka) |
| ClickHouse недоступен | `make health` — healthcheck ждёт таблицу `device_outbox` в базе `CLICKHOUSE_DB`; порт HTTP `8123` (native на хосте — `9010`); `CLICKHOUSE_DATABASE=iot_platform`; `01-schema.sh` выполняется только на пустом томе — после его правки `make clean && make up` |
| outbox не публикуется | `make redis-cli` → `GET outbox:lease`, `PTTL outbox:lease` (кто держит аренду); метрика `outbox_pending_count` растёт; `outbox_publish_fail_total` и логи со `status=FAILED` (`last_error` в `device_outbox`); записи с `attempts >= OUTBOX_MAX_ATTEMPTS` больше не выбираются |
| аренда не освобождается или пачка останавливается | аренду продлевает фоновый поток каждые `OUTBOX_LEASE_TTL_MS / 3` и проверки перед каждой записью; «Outbox lease lost» в логе — продлить не удалось (Redis недоступен, процесс замер дольше TTL, ключ удалён вручную): пачка остановлена, записи выберет следующая итерация; «Outbox lease expired before the iteration finished» без «lease lost» — TTL слишком мал для периода продления; значение ключа — токен владельца, Lua-скрипты продлевают и удаляют ключ только при совпадении токена; после падения экземпляра аренда исчезнет сама через TTL |
| нет трассировок | запущен ли профиль `observability`; `MANAGEMENT_OTLP_ENDPOINT` (`http://alloy:4320/v1/traces` в compose, `http://localhost:4318/v1/traces` из IDE — напрямую в Tempo); Alloy: http://localhost:12345 → компоненты `otelcol.*`; Tempo healthy; интервал поиска в Grafana захватывает время событий |
| нет логов в Loki | `infrastructure/config/alloy/config.alloy`: фильтр по метке `com.docker.compose.project` = `COMPOSE_PROJECT_NAME`; Alloy видит `/var/run/docker.sock`; метки `service`/`container`; запрос `{service="events-collector-service"}` |
| панель логов в Grafana: `timeout awaiting response headers` | после долгого сбоя (например, ClickHouse недоступен) в логах много стек-трейсов, и ответ Loki превышает лимит gRPC; в `loki-config.yaml` лимит поднят до 16 МБ (`grpc_server_max_*_msg_size`) — после правки `docker compose -f infrastructure/docker-compose.yaml restart loki` |
| сборка образа: `failed to resolve source metadata for docker.io/docker/dockerfile` | временно недоступен Docker Hub (фронтенд `# syntax=docker/dockerfile:1.7`); повторить сборку или заранее `docker pull docker/dockerfile:1.7` |
| сервис не стартует: `input/output error` при `docker pull`/`build` | переполнен диск VM Docker или диск хоста; освободить место (`docker builder prune -af`, удаление неиспользуемых образов) и перезапустить Docker Desktop |
| нет строк в `device_publication_audit`, ClickHouse unhealthy после обновления | стенд поднят до появления таблицы: `02-audit.sh` выполняется только на пустом томе — создать таблицу вручную (раздел 7); при ошибке записи аудита в логе сервиса — «Publication audit record not written» |
| публикация в отдельном трейсе, а не в трейсе события | запись принята до добавления колонок `trace_id`/`span_id` (у неё они пустые) — так и должно быть; если пусто у новых записей — не выполнен `ALTER` из раздела 7 или ingest шёл без трассировки |
| сообщения events не читаются, лаг растёт | логи сервиса со `status=FAILED`: Schema Registry недоступен — раздел ждёт с backoff до 10 с без ограничения, после восстановления чтение продолжится; ошибка ClickHouse — `EVENTS_MAX_ATTEMPTS` попыток, затем `FailedEvent` уходит в `failed-events` и раздел идёт дальше. Раздел стоит и тогда, когда `FailedEvent` не удаётся опубликовать — в логе ошибка публикации, смещение не подтверждается; проверить тему `failed-events` и `make health` |
| сообщения в `failed-events` | сборщик не смог обработать сообщение: не десериализовалось, не прошло валидацию или не записалось в хранилище за `EVENTS_MAX_ATTEMPTS` / `DEVICES_MAX_ATTEMPTS` попыток; код, тип и причина — в теле `FailedEvent` и в объекте MinIO (раздел 23.4), лог со `status=FAILED_EVENT`; после исправления источника сообщение можно отправить заново |
| объекты не появляются в бакете `failed-events` | `docker compose ps failed-events-processor`, лог процессора; лаг группы `failed-events-processor` (дашборд процессора) растёт — MinIO недоступен (`make minio-check`): группа повторяет запись и смещение не двигает; `failed_events_archive_errors_total` по причине; нечитаемая запись самой темы — объект с `kind = unreadable` |
| `shard-replication-init` завершился с кодом ≠ 0, экспортёры и реплики не стартуют | `make logs S=shard-replication-init`. «`SHARD_EXPORTER_PASSWORD не задан`» — переменной нет в `.env` (compose не читает `.env.example`); пароль экспортёра — без пробелов (`malformed dsn`). Скрипт идемпотентен: после исправления `make up` |
| реплика шарда не в режиме `streaming` | `make replication-status` (код выхода 1 при сбое): на шарде — клиент `walreceiver` и слот `replica_N`, на реплике — режим восстановления. Слот со `wal_status: lost` пересоздаётся `shard-replication-init`; реплика отстала дольше `max_slot_wal_keep_size` (1 ГБ WAL) — удалите её контейнер и том (`postgres-shard-N-replica-data`), `make up` снимет новый `pg_basebackup` |
| device-collector-service не стартует, `db` в `/actuator/health` = `DOWN` | Proxy не готов или шарды недоступны: `make health`, `make logs S=shardingsphere-proxy`; Proxy ждёт `db-migrator` — при ошибке миграций (`schema versions differ between shards`) стенд дальше не поднимается: `make logs S=db-migrator` |
| таргет `postgres` (платформенный экспортёр) — `down` в Alloy | сервис входит в профиль `platform`, который не запущен; на реестр устройств, приём событий и архив ошибок не влияет (раздел 10) |
| `alloy` в состоянии `Restarting`, логи и трейсы не доходят | `make logs S=alloy`: `/etc/alloy/config.alloy:N:M: missing ','` — в `infrastructure/config/alloy/config.alloy` у полей `expressions = { … }` запятая нужна после каждого элемента, включая последний |
| метрик шардов или Proxy нет в Mimir | профиль `observability` не запущен; `postgres-exporter-shard-*` стартует после `shard-replication-init`; Proxy отдаёт метрики, только если `PROXY_AGENT_ENABLED=true` (`docker compose … exec shardingsphere-proxy env \| grep AGENT`) |
| лаг consumer group отрицательный (`-1`) | у группы ещё нет подтверждённого offset в разделе (в раздел не приходили сообщения) — kafka-exporter отдаёт `-1`; после первого обработанного сообщения лаг станет 0 |
| порт занят | поменять `*_PORT` / `EVENTS_COLLECTOR_PORTS` в `.env` |
| `check-local.sh`: «.env not found» | создать корневой `.env`: `cp .env.example .env` |
| ClickHouse падает (`Exited (132)`, в `clickhouse-server.err.log` — `Illegal instruction`) на `SELECT ... FINAL` | Apple M4 + Docker Desktop: arm64-сборка ClickHouse 26.2 получает SIGILL, amd64-образ через Rosetta работает. В `.env` задано `CLICKHOUSE_PLATFORM=linux/amd64`; интеграционные тесты на macOS с Apple Silicon тоже берут amd64 (переопределяется переменной `CLICKHOUSE_PLATFORM`). На Linux/x86 amd64 — нативная платформа |
| `No space left on device` в логах Kafka/ClickHouse | заполнен диск VM Docker (`docker system df`) — освободить место или увеличить Disk usage limit в Docker Desktop, затем пересоздать том Kafka (`make kafka-reset`): брокер помечает каталог логов как сбойный |

## 19. device-collector-service (реестр устройств)

### 19.1 Что делает

1. читает `devices` по одному сообщению (`max-poll-records: 1`, `enable-auto-commit: false`, `ack-mode: manual_immediate`);
2. проверяет `DeviceInfo` (`DeviceInfoValidator`): невалидное сообщение сразу уходит в `failed-events`;
3. применяет его к реестру в **одной локальной транзакции на шарде устройства** через ShardingSphere-Proxy:
   `SELECT … FOR UPDATE` строки устройства → исход события → запись в журнал `processed_device_events`
   (`INSERT … ON CONFLICT DO NOTHING`) → вставка или обновление `devices`;
4. подтверждает offset **только после `COMMIT`** (либо после публикации `FailedEvent` в `failed-events`);
5. адресов шардов не знает: один datasource — логическая база `devices` в Proxy (`DEVICES_DB_URL`); какой шард выполнил
   запрос, видно из `RETURNING current_database()`.

Тема `devices` несёт и события роутера (поле `operation` не задано), и команды device-service (`CREATE`, `UPDATE`,
`DELETE`; ADR-0002, ADR-0005). Команда администратора применяется по `managed_at` и `deleted_at`; событие роутера
не воскрешает устройство, удалённое администратором, и не перезаписывает поля, заданные администратором.
После `COMMIT` сервис сбрасывает кэш device-service в Redis: `floor = max(floor, version)` в отдельном ключе
`device:floor:v1:{deviceId}`, старые данные из кэша удаляются (Lua, `raise-floor.lua`). Порог живёт дольше кэша
(`DEVICE_CACHE_FLOOR_TTL`): в одном ключе с ответом он истекал вместе с ним, и отставание реплики дольше
`DEVICE_CACHE_TTL` снова возвращало старые данные (ADR-0003). Известное ограничение: если отставание переживёт и
`DEVICE_CACHE_FLOOR_TTL`, старая версия может лечь в кэш ещё на один `DEVICE_CACHE_TTL` — срок выбирается больше
худшего ожидаемого отставания. Ошибка Redis не задерживает offset: пишется WARN и
`devices_cache_invalidations_total{result=error}`.
Схема потоков — `diagrams/dcs-operations-sequence.mmd`.

**Идемпотентность.** Исход события определяется состоянием строки: повторная доставка того же `eventId` (журнал вернул
0 строк) — `DUPLICATE`, ничего не меняется и `seen_count` не растёт; событие со снимком старше последнего применённого
(`last_state_at`) — `STALE`: только `seen_count + 1`, более старое сообщение не перезаписывает более новое; иначе —
`APPLIED`; `IGNORED` — команда по удалённому устройству, событие роутера для устройства, удалённого администратором, или событие
роутера `DELETE` без снимка для управляемого устройства (учитывается в `seen_count`, состояние не меняется). Снимок регистрации, пришедший после более поздней телеметрии, применяется. События одного устройства
обрабатываются строго по очереди (`FOR UPDATE`, ключ `deviceId` в теме).

### 19.2 Ошибки и `failed-events`

| Ошибка | Что происходит |
|---|---|
| невалидное сообщение (нет обязательных полей, время в далёком будущем) или нечитаемое (не Avro, схемы нет) | сразу `FailedEvent` (`VALIDATION_FAILED` или `DESERIALIZATION_FAILED`, `PERMANENT`) в `failed-events`, без повторов; `status=FAILED_EVENT` |
| ошибка записи в PostgreSQL (шард или Proxy недоступны, тайм-аут, сбой маршрутизации) и непредвиденная ошибка | `DEVICES_MAX_ATTEMPTS` попыток с паузой `DEVICES_RETRY_INTERVAL`, дальше вдвое (по умолчанию 3 попытки: паузы 1 с и 2 с), затем `FailedEvent` (`STORAGE_UNAVAILABLE`, `TRANSIENT`) в `failed-events`; остальные сообщения раздела продолжают обрабатываться |
| Schema Registry недоступен | повтор без ограничения с паузой до 10 с: сбой инфраструктуры, а не сообщения |
| не удалось опубликовать в `failed-events` | сообщение не подтверждено и будет обработано снова |

`FailedEvent` несёт исходные байты ключа и значения (до разбора Avro их сохраняет `RawKeepingDeserializer` в заголовках
`x-raw-key` и `x-raw-value`), координаты исходного сообщения, код и тип ошибки; публикует его `DefaultErrorHandler` через
`FailedEventRecoverer` (бизнес-сервис в публикации не участвует), а offset подтверждается только после ответа брокера. Недоступность одного шарда не останавливает
устройства другого шарда (`ItDeviceCollectorTest.givenShardDown_whenConsumed_thenOtherShardProcessed`).

### 19.3 Параметры

Подключения и пароли — только из переменных окружения (в репозитории их нет), значения по умолчанию — в `.env.example`:

| Переменная | Назначение | По умолчанию |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS`, `SCHEMA_REGISTRY_URL` | Kafka и Schema Registry | задаёт compose / `.env` |
| `DEVICE_COLLECTOR_CONSUMER_GROUP` | consumer group | `device-collector` |
| `KAFKA_DEVICES_TOPIC`, `KAFKA_FAILED_EVENTS_TOPIC` | входная тема и тема необработанных сообщений | `devices`, `failed-events` |
| `DEVICES_DB_URL`, `DEVICES_DB_USERNAME`, `DEVICES_DB_PASSWORD` | логическая база `devices` в Proxy (пароль — `SHARDING_PROXY_PASSWORD`); `connectTimeout` и `socketTimeout` в URL compose берёт из двух переменных ниже | задаёт compose |
| `DEVICES_DB_CONNECT_TIMEOUT_S`, `DEVICES_DB_SOCKET_TIMEOUT_S` | `connectTimeout` и `socketTimeout` соединения сервиса с Proxy, секунды; сокет держать больше `SHARD_STATEMENT_TIMEOUT_MS` | `3`, `15` |
| `DEVICES_MAX_ATTEMPTS` | всего попыток записи, включая первую | `3` |
| `DEVICES_RETRY_INTERVAL` | пауза перед второй попыткой | `1s` |
| `DEVICES_RETRY_MULTIPLIER` | во сколько раз растёт каждая следующая пауза | `2.0` |
| `DEVICES_MAX_FUTURE_SKEW` | на сколько время события может опережать часы сервиса; позже - сообщение невалидно | `1d` |
| `DEVICES_SHARD_CACHE_TTL` | как долго сервис помнит шард устройства (определяется через `PREVIEW` в Proxy) | `5m` |
| `DEVICES_DB_POOL_SIZE` | размер пула соединений с Proxy | `5` |
| `DEVICES_DB_CONNECTION_TIMEOUT_MS` | сколько ждать свободное соединение из пула, мс | `2000` |
| `FAILED_EVENTS_PUBLISH_TIMEOUT`, `FAILED_EVENTS_MAX_BLOCK_MS`, `FAILED_EVENTS_REQUEST_TIMEOUT_MS`, `FAILED_EVENTS_DELIVERY_TIMEOUT_MS` | продюсер `failed-events`: ожидание ответа брокера, блокировка при отправке, ответ брокера, общий срок доставки (общие с events-collector-service) | `15s`, `5000`, `5000`, `15000` |
| `REDIS_TIMEOUT`, `REDIS_PASSWORD`, `REDIS_SENTINEL_MASTER`, `REDIS_SENTINEL_NODES` | Redis через Sentinel: тайм-аут команд, пароль узлов, имя основного узла и узлы Sentinel (профиль `docker`) | `2s`; задаёт compose / `.env` |
| `DEVICE_CACHE_FLOOR_TTL` | срок ключа порога `device:floor:v1:{deviceId}`; тот же срок задаёт device-service | `24h` |
| `DEVICES_CONSUMER_METADATA_MAX_AGE_MS` | как часто потребитель `devices` обновляет метаданные: добавленный к теме раздел читается с начала не позже этого срока, мс | `60000` |
| `APP_INSTANCE_ID` | `instanceId` в метриках и логах | hostname |
| `MANAGEMENT_OTLP_ENDPOINT` | OTLP-экспорт трейсов | `http://alloy:4320/v1/traces` в compose |

Тайм-ауты запросов к шардам задаёт Proxy (`database-devices.yaml`: `connectionTimeoutMilliseconds`,
`statement_timeout`, `lock_timeout` в URL источников), значения берутся из `.env` и передаются контейнеру Proxy:

| Переменная | Назначение | По умолчанию |
|---|---|---|
| `SHARD_STATEMENT_TIMEOUT_MS` | запрос дольше этого срока отменяет сам шард (отмена со стороны клиента через Proxy не работает) | `5000` |
| `SHARD_LOCK_TIMEOUT_MS` | ожидание блокировки на шарде | `3000` |
| `SHARD_CONNECTION_TIMEOUT_MS` | сколько Proxy ждёт соединение с шардом | `3000` |

По истечении этих сроков обработка устройства прерывается, а после `DEVICES_MAX_ATTEMPTS` попыток `FailedEvent` уходит в
`failed-events`. `connectTimeout` и `socketTimeout` соединения сервиса с Proxy - переменные `DEVICES_DB_CONNECT_TIMEOUT_S`
и `DEVICES_DB_SOCKET_TIMEOUT_S` (в `DEVICES_DB_URL`, собирает `docker-compose.yaml`). Остальные тайм-ауты, число попыток, паузы и их рост, пул - переменные из
таблицы выше; значения по умолчанию в `application.yaml` совпадают с `.env.example`. Фиксированы только значения,
на которых держится поведение сервиса: `max-poll-records: 1`, ручное подтверждение offset, `acks: all`,
`auto.register.schemas: false`.

### 19.4 Данные в PostgreSQL

Схема одинакова на каждом шарде (миграции db-migrator, раздел 20); шардируются по `device_id`:

* `devices` — текущее состояние устройства: последний применённый снимок (имя, ОС и её версия, прошивка, статус,
  настройки, атрибуты, сенсоры), `seen_count`, `first_seen_at`, `last_event_at`, `last_state_at`, мягкое удаление `deleted_at`, `version` (растёт при каждом изменении; по нему сбрасывается кэш), `managed_at` (время
  последней команды администратора), `deleted_by` (`ADMIN` у удаления администратором) — миграция `V3__device_management.sql`;
* `processed_device_events` — журнал обработанных событий `(device_id, event_key)` с исходом (`APPLIED`, `STALE`, `IGNORED`) и
  положением в Kafka (тема, раздел, offset): защита от повторной доставки. Журнал и устройство лежат на одном шарде
  (связанные таблицы Proxy), транзакция не распределённая.

### 19.5 Наблюдаемость

Метрики, логи и трейсы — в разделе 16: job `device-collector-service`, дашборд «IoT Platform — device-collector-service»,
метка `shard` в логах и метриках записи, трейс `devices process` продолжает трейс events-collector-service.

### 19.6 Пакеты

`com.github.gluhov.iotplatform.devicecollector`: `domain.model` (`DeviceRecord`, `DeviceChange`, `ProcessingOutcome`,
`FailureReason`, …), `domain.exception` (`InvalidDeviceInfoException` — без повтора, `DeviceNotStoredException`,
`StorageAccessException` — повтор), `domain.port.in`/`out` (`ProcessDeviceInfoUseCase`, `FindDeviceUseCase` /
`DeviceRepository`, `TransactionRunner`, `ShardResolver`, `DeviceMetrics`), `domain.service` (`DeviceRegistryService`,
`DeviceInfoValidator`, `DeviceInfoMapper`, `DeviceQueryService`), `adapter.in.kafka` (`DeviceInfoListener`),
`adapter.in.web` (`DeviceController`), `adapter.out.postgres` (`JdbcDeviceRepository`, `JdbcTransactionRunner`,
`ProxyShardResolver`), `adapter.out.redis` (`RedisDeviceCacheInvalidator`, Lua `raise-floor.lua`; порт `DeviceCacheInvalidator`), `adapter.out.kafka` (`FailedEventRecoverer`), `config` (`KafkaConfig` — ошибки и публикация в `failed-events`, `KafkaErrorClassifier`, `ProcessingProperties`,
`ObservationConfig`), `support` (`MetricsFacade`). Домен не зависит от Kafka и JDBC (`ArchitectureTest`).

### 19.7 Миграций в сервисе нет

В `services/device-collector-service` нет Flyway и DDL: схему создаёт только `db-migrator` (раздел 20).

### 19.8 Тесты

* Unit (158): `DeviceRegistryServiceTest` (исходы `APPLIED`/`STALE`/`DUPLICATE`, транзакция), `DeviceInfoValidatorTest`,
  `DeviceInfoMapperTest`, `DeviceInfoListenerTest` (ack только после записи), `KafkaConfigTest` (невалидное —
  сразу в `failed-events`; сбой хранилища — повторы и `failed-events`; публикация не удалась — не подтверждено; паузы 1 с и 2 с),
  `FailedEventRecovererTest` (коды и типы ошибок, исходные байты, публикация не удалась — исключение и ни одной метрики),
  `KafkaErrorClassifierTest`, `JdbcTransactionRunnerTest`, `ProxyShardResolverTest`, `SqlErrorsTest`,
  `ContractCompatibilityTest`, `DeviceControllerTest`, `MetricsFacadeTest`, `NoOffsetRecoveringConsumerTest`
  (раздел без смещения — в начало, выход за диапазон пробрасывается), `DevicesConsumerOffsetsTest`, `ArchitectureTest`.
* Интеграционные (29, Testcontainers — Kafka, Schema Registry, **два контейнера PostgreSQL и ShardingSphere-Proxy**,
  схема — через db-migrator): `ItDeviceCollectorTest` — устройство сохранено на ожидаемом шарде;
  `givenDeviceInfo_whenConsumed_thenStoredOnItsShard` проверяет **напрямую в шардах**, что запись есть на шарде,
  который вернул Proxy, и её нет на другом; много устройств распределяются по обоим шардам; повторное сообщение не
  меняет запись (`seen_count`), более старое не перезаписывает более новое; невалидное и нечитаемое сообщение — в
  `failed-events`, следующее обработано; остановленный шард не мешает устройствам другого; метрики; `health` = `DOWN`,
  когда Proxy недоступен.
* `make dcs-test`, `make dcs-it`, `make dcs-coverage` (порог 70 %).
* Быстрая проверка поднятого стенда — `make dcs-quick-check` (то же: `services/device-collector-service/scripts/quick-check.sh`
  из любого каталога или `./gradlew :services:device-collector-service:quickCheck`). Скрипт подбирает по правилу
  шардирования по одному устройству для каждого шарда, отправляет их в `devices` и для каждого ждёт сохранения
  (`CHECK_TIMEOUT`, по умолчанию 60 с), проверяет **напрямую в шардах**, что строка есть на ожидаемом шарде и её нет на
  другом, затем читает устройство через Proxy и REST (поле `shard`). Успех — `All checks passed`, иначе номер упавшего
  шага. Устройства `quick-check-*` остаются в реестре.

## 20. База данных реестра устройств: шарды, Proxy, миграции, реплики, резервные копии

### 20.1 Шарды и ShardingSphere-Proxy

* Два шарда PostgreSQL 18: контейнеры `postgres-shard-0` и `postgres-shard-1`, базы `shard_0` и `shard_1`,
  пользователь `SHARD_DB_USER`.
* **ShardingSphere-Proxy 5.5.3 — отдельный контейнер** `shardingsphere-proxy` (хост-порт `SHARDING_PROXY_PORT`, по
  умолчанию 3307). Конфигурация — в репозитории, `infrastructure/config/shardingsphere/`: `global.yaml` (пользователи) и
  `database-devices.yaml` (источники данных и правила шардирования). Это шаблоны: пароли и имена пользователей
  подставляет `render-config.sh` из переменных окружения при старте контейнера (Proxy 5.5.3 сам не раскрывает
  переменные окружения в YAML); в репозитории паролей нет.
* Приложение видит логическую базу `devices` как обычный PostgreSQL. Таблицы `devices` и `processed_device_events`
  шардируются по **`device_id`** стратегией по хешу: `shard_${(device_id.hashCode() % 2).abs()}` (алгоритм `INLINE`:
  `HASH_MOD` в 5.5.3 допустим только для autoTables, которые дают разные имена таблиц на шардах). Таблицы связаны
  (`bindingTables`): запись и журнал устройства всегда на одном шарде. Запрос по `device_id` уходит на один шард.
* В журнале Proxy (`sql-show: true`) для каждого запроса есть логический и фактический SQL с именем шарда:
  `Actual SQL: shard_0 ::: …` (`make logs S=shardingsphere-proxy`).
* Проверить маршрутизацию и выполнить SQL через Proxy: `make proxy-sql`, `make shard-of` (раздел 21).

### 20.2 Миграции — db-migrator (Flyway)

* Отдельная одноразовая задача `db-migrator` (образ из `services/db-migrator`), миграции —
  `services/db-migrator/src/main/resources/db/migration/devices/` (`V1__devices.sql` — таблицы `devices` и
  `processed_device_events`, `V2__device_profile.sql` — колонки `name`, `os_name`, `os_version` через
  `ADD COLUMN IF NOT EXISTS`). В device-collector-service миграций нет.
* **Как применяется к шардам:** одни и те же миграции выполняются **напрямую на каждый шард по очереди**, не через
  Proxy: DDL должен попасть на все узлы, а Proxy маршрутизирует запросы по ключу шардирования. После применения задача
  сверяет версию схемы на всех шардах; расхождение — код выхода 1, и стенд дальше не поднимается (Proxy и сервис ждут
  успешного завершения `db-migrator`). Подключение к только что стартовавшему шарду повторяется до ≈ 20 с.
* Повторный запуск применяет 0 миграций (Flyway пропускает применённые версии), изменённая задним числом миграция —
  ошибка `validate`. Правило для новых миграций: только вперёд, обратно совместимые (новые колонки необязательные),
  с `IF NOT EXISTS`.

### 20.3 Реплики шардов

* У каждого шарда есть **реплика только для чтения с потоковой репликацией**: `postgres-shard-0-replica` и
  `postgres-shard-1-replica`. Чтение направляется на реплики только у device-service: логическая база `devices_read`
  в Proxy (`infrastructure/config/shardingsphere/database-devices_read.yaml`) указывает лишь на реплики, а запись идёт через
  базу `devices` на primary (`database-devices.yaml`), поэтому device-service не обращается к основным узлам шардов (ADR-0004).
* Роль `replicator` (`LOGIN REPLICATION`, пароль `SHARD_REPLICATION_PASSWORD`) и физический слот `replica_N` на каждом шарде
  создаёт идемпотентная задача `shard-replication-init`; `config/postgres/pg_hba.conf` пускает `replicator` только в
  репликацию, обычный вход этой ролью отклонён. Реплика на первом старте снимает `pg_basebackup` с шарда
  (`init/shards/replica-entrypoint.sh`) и работает в режиме standby (`hot_standby=on`, `hot_standby_feedback=on`).
* `max_slot_wal_keep_size=1GB`: остановленная реплика не заполнит диск шарда — после 1 ГБ WAL слот отключается (реплику
  пересоздают, раздел 18).
* Проверка: `make replication-status` — на шарде клиент `walreceiver` в состоянии `streaming`, слот `replica_N`
  активен; на реплике режим восстановления (только чтение) и приёмник WAL `streaming`; код выхода 1 при сбое.
  Реплика отвергает запись (`SHOW transaction_read_only` = `on`), строка, записанная через Proxy, появляется на реплике
  своего шарда.

### 20.4 Резервное копирование и восстановление

* `make shard-backup` (`infrastructure/config/postgres/shard-backup.sh`) создаёт **копию каждого шарда** в
  `backups/<UTC-время>/` (каталог не в Git): `shard_0.dump`, `shard_1.dump` (`pg_dump`, формат custom) и
  `manifest.txt` — число строк `devices` и `processed_device_events`, версия схемы Flyway, SHA-256 файлов, до 5
  `deviceId` каждого шарда для проверки и позиции группы `device-collector` в теме `devices` **по каждому разделу**
  (подтверждённый offset, а у раздела без коммита - его начало). Не получилось прочитать Kafka - копия не создаётся.
  Копия снимается **с реплики**, сервисы не останавливаются; незаконченная копия остаётся `<время>.partial` и
  `shard-restore` её не возьмёт.
* `make shard-restore CONFIRM=yes [BACKUP=backups/<время>]` **удаляет данные шардов и их реплик** и восстанавливает из
  копии (без `CONFIRM=yes` — отказ). Порядок: проверка SHA-256, остановка device-collector-service и Proxy, чистые
  шарды и `pg_restore` одной транзакцией, пересоздание ролей, слотов и реплик, возврат позиций группы по всем
  разделам к моменту копии (в том числе у разделов, где коммитов тогда ещё не было, - к началу) и сверка с Kafka,
  запуск Proxy и сервиса; манифест без позиций или с другим набором разделов отвергается до остановки сервисов; устройства из manifest проверяются чтением через Proxy. Журнал `processed_device_events`
  отсекает повторы при повторной обработке сообщений после копии.
* Копии в MinIO: контейнер `backup-runner` по расписанию `BACKUP_SCHEDULE` (по умолчанию `0 3 * * *`, UTC) кладёт копии шардов
  (тот же `shard-backup.sh`) в `backups/postgres/<метка>/`, а `BACKUP DATABASE … TO S3` ClickHouse — в `backups/clickhouse/<метка>/`;
  `make backup` — то же сейчас, `make backup-list` — метки копий. `make shard-backup` остаётся копией на локальный диск: один и
  тот же скрипт. Восстановление из MinIO: `make shard-restore FROM=minio BACKUP=<метка> CONFIRM=yes` и
  `make clickhouse-restore BACKUP=<метка>` (раздел 23.6, ADR-0017).
* Это логическая копия на момент запуска, а не восстановление на момент времени (PITR: base backup + архив WAL).

## 21. Как проверить, на какой шард попал `deviceId`

Правило: `shard_N`, где `N = abs(hashCode(deviceId) % 2)` (Java `String.hashCode()`, знак остатка у делимого, затем
модуль). Например, `dev-1` и `sensor-42` → `shard_1`, `abc` и `device-7` → `shard_0`. Практически — четырьмя способами:

**1. Через Proxy — до записи и после.** `PREVIEW` показывает, куда Proxy отправит запрос, не выполняя его:

```bash
make shard-of ID=dev-1
#  data_source_name |                         actual_sql
# ------------------+-------------------------------------------------------------
#  shard_1          | SELECT * FROM devices WHERE device_id = 'dev-1'
```

**2. Через REST device-collector-service** — в ответе поле `shard` (база шарда, вернувшая строку):

```bash
curl -s http://localhost:8095/api/v1/devices/<deviceId>     # порт — make urls (DEVICE_COLLECTOR_PORTS)
# {"deviceId":"…","shard":"shard_0","seenCount":2, …}       # 404 — устройства нет в реестре
```

**3. Напрямую в шардах** — запись есть на ожидаемом шарде и нет на другом (так же проверяет интеграционный тест):

```bash
set -a; source .env; set +a
ID=<deviceId>
for n in 0 1; do
  echo -n "shard_$n: "
  docker compose -f infrastructure/docker-compose.yaml exec -T postgres-shard-$n \
    psql -U "$SHARD_DB_USER" -d "shard_$n" -tA -c "SELECT count(*) FROM devices WHERE device_id = '$ID'"
done
# shard_0: 1
# shard_1: 0
```

**4. По логам.** device-collector-service пишет шард в каждую строку обработки (`shard`): в Loki
`{service="device-collector-service"} | json | deviceId="<deviceId>"`; Proxy — в журнале (`Actual SQL: shard_0 ::: …`).

Через Proxy можно посмотреть и сам реестр: `make proxy-sql SQL="SELECT device_id, seen_count, last_event_type FROM devices LIMIT 5"`.

## 22. device-service (управление устройствами)

REST-API устройств для сервисов-потребителей (например, API Orchestrator). `GET` читает карточку: Redis-кэш, при промахе — реплики шардов через логическую базу `devices_read` в Proxy (ADR-0004). `POST`, `PUT` и `DELETE` не пишут в базу: они публикуют команду `DeviceInfo` (`operation` = `CREATE` / `UPDATE` / `DELETE`) в тему `devices` и отвечают `202` после подтверждения Kafka. Команду применяет device-collector-service (раздел 19), поэтому изменение видно в `GET` не сразу. Принимаются только сервисные токены Keycloak (ADR-0007). Контракт — `services/device-service-client/src/main/openapi/device-service.yaml`; клиент публикуется `make ds-client-release` (необратимо, выполняет человек).

### 22.1 Запуск

device-service входит в базовый стенд вместе с Keycloak (realm `iot-platform` импортируется из `infrastructure/config/keycloak/iot-platform-realm.json`), Redis с Sentinel и двумя экземплярами сервиса:

```bash
make up                       # с трассами и метриками device-service: make up PROFILES=observability
make ds-quick-check           # токен, CRUD через REST, данные в реплике за 5 с, 401 без токена
docker compose --env-file .env -f infrastructure/docker-compose.yaml ps device-service
```

Порты на хосте берутся из диапазона `DEVICE_SERVICE_PORTS` (по умолчанию `8105-8106`). Порт узнавать командой, не числом; `--index` — номер экземпляра:

```bash
docker compose --env-file .env -f infrastructure/docker-compose.yaml port --index 1 device-service 8080
```

`make urls` порт device-service пока не выводит. Management-порт (`DEVICE_SERVICE_MANAGEMENT_PORT`, по умолчанию 8081) отдаёт `/actuator/health` и `/actuator/prometheus` без токена; на хост он не публикуется, доступен из сети Compose (healthcheck и Prometheus). На основном порту actuator не открыт.

### 22.2 Сервисный токен

Токен получают по client credentials. Клиенты realm `iot-platform`:

| Клиент | Секрет (переменная `.env`) | Роли |
|---|---|---|
| `device-service-consumer` | `DEVICE_SERVICE_CONSUMER_SECRET` | `devices.read`, `devices.write` |
| `device-service-reader` | `DEVICE_SERVICE_READER_SECRET` | `devices.read` |

Значения секретов — в вашем `.env` (в `.env.example` стоят заглушки `change_me_*`); в командах и документах их не пишут.

```bash
set -a; . ./.env; set +a
KC=http://localhost:${KEYCLOAK_PORT}/realms/${KEYCLOAK_REALM}/protocol/openid-connect/token
TOKEN=$(curl -s -X POST "$KC" -d grant_type=client_credentials -d client_id=device-service-consumer \
  -d client_secret="${DEVICE_SERVICE_CONSUMER_SECRET}" | python3 -c 'import sys,json; print(json.load(sys.stdin)["access_token"])')
PORT=$(docker compose --env-file .env -f infrastructure/docker-compose.yaml port --index 1 device-service 8080 | sed 's/.*://')
API=http://localhost:${PORT}/api/v1/devices
```

Токен берётся с хоста по `localhost:${KEYCLOAK_PORT}`: `iss` должен совпадать с `KEYCLOAK_ISSUER_URI`. Аудитория — `device-service` (`DEVICE_SERVICE_AUDIENCE`).

### 22.3 Примеры запросов

```bash
# без токена -> 401
curl -s -o /dev/null -w '%{http_code}\n' "$API/dev-42"

# POST -> 202, заголовок Location: /api/v1/devices/dev-42; тело: deviceId, operation, commandId, acceptedAt
curl -s -i -X POST "$API" -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"deviceId":"dev-42","tenantId":"t-1","deviceType":"router","status":"ACTIVE","name":"Роутер склада"}'

# GET -> 200 (повторять до 5 с: команда применяется асинхронно; до этого возможен 404)
curl -s "$API/dev-42" -H "Authorization: Bearer $TOKEN"

# тот же POST ещё раз -> 409 DEVICE_ALREADY_EXISTS

# PUT заменяет поля администратора целиком; tenantId, deviceType, status обязательны -> 202
curl -s -i -X PUT "$API/dev-42" -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"tenantId":"t-1","deviceType":"router","status":"MAINTENANCE","name":"Роутер цеха"}'

# PUT без обязательных полей -> 400 VALIDATION_FAILED, поля перечислены в errors

# DELETE -> 202; после применения GET -> 404 DEVICE_NOT_FOUND
curl -s -i -X DELETE "$API/dev-42" -H "Authorization: Bearer $TOKEN"
```

| Код | Когда | `code` (Problem Details) |
|---|---|---|
| 202 | команда принята Kafka (POST, PUT, DELETE); `Location` указывает на ресурс | — |
| 200 | GET, устройство есть | — |
| 400 | тело не прошло проверку (в том числе `null` в `settings`, `attributes` или среди их значений) | `VALIDATION_FAILED` |
| 401 | нет токена, он недействителен или выдан для другой аудитории | `UNAUTHORIZED` |
| 403 | пользовательский токен, не сервисный | `SERVICE_TOKEN_REQUIRED` |
| 403 | сервисный токен без нужной роли (например, `device-service-reader` на POST) | `FORBIDDEN` |
| 404 | устройства нет или оно удалено | `DEVICE_NOT_FOUND` |
| 409 | POST для уже существующего устройства | `DEVICE_ALREADY_EXISTS` |
| 503 | Kafka не подтвердила команду за `DEVICE_COMMAND_SEND_TIMEOUT` (повтор безопасен) | `COMMAND_NOT_ACCEPTED` |
| 503 | GET: Proxy или реплика шарда недоступны при промахе кэша; PUT, POST, DELETE: реплика недоступна, а карточки в кэше нет (или недоступен и Redis) | `READ_MODEL_UNAVAILABLE` |

Тело запроса и `null`: `settings` и `attributes` — карты строк, `null` у самой карты и у любого её значения контракт не
допускает — `400 VALIDATION_FAILED` с полем в `errors[]`, команда не публикуется. Поля, которого нет в теле, — пустая
карта (в сообщении `devices` — пустые карты).

Предварительная проверка записи (PUT, POST, DELETE): есть ли устройство, решает реплика (`devices_read`). Реплика
недоступна — карточка ищется в кэше: нашлась — команда проходит проверку, не нашлась или Redis тоже недоступен —
`503 READ_MODEL_UNAVAILABLE`, команда не публикуется. Ответ по кэшу считает счётчик
`device_command_precheck_cache_total{operation,result=hit|miss|error}`; пока реплика доступна, кэш при записи не
читается. Проверка предварительная: окончательно решает владелец данных — device-collector-service.

### 22.4 Переменные окружения

Добавлены в `.env.example` относительно ветки `module-4-design`. Compose не подставляет значения по умолчанию, кроме двух: `COMPOSE_PROJECT_NAME` (по умолчанию `iot-platform`) и `DEVICE_COLLECTOR_CONSUMER_GROUP` (по умолчанию `device-collector`). Остальные перенесите в свой `.env`, иначе стенд не стартует. Значения-заглушки — в `.env.example`.

| Переменные | Назначение | Где описано |
|---|---|---|
| `DEVICE_SERVICE_IMAGE_TAG`, `DEVICE_SERVICE_PORTS` | тег образа; диапазон портов хоста (два экземпляра) | `.env.example`; plan.md, «Переменные окружения» |
| `DEVICE_SERVICE_MANAGEMENT_PORT` | management-порт (health, prometheus), не публикуется | `.env.example`; `infrastructure/config/alloy/config.alloy` (`sys.env`), healthcheck |
| `DEVICE_COMMAND_SEND_TIMEOUT` | ожидание подтверждения Kafka при записи | `.env.example`; раздел 22.3 |
| `SCHEMA_REGISTRY_HTTP_CONNECT_TIMEOUT_MS`, `SCHEMA_REGISTRY_HTTP_READ_TIMEOUT_MS`, `SCHEMA_REGISTRY_MAX_RETRIES` | клиент Schema Registry в device-service: соединение и чтение (мс), повторы (`1000`, `2000`, `0`) | `.env.example`; инвариант ниже |
| `DEVICE_CACHE_TTL` | срок кэша карточки устройства в device-service | `.env.example`; раздел 19.3 |
| `DEVICES_READ_DB_URL`, `DEVICES_READ_DB_USER`, `DEVICES_READ_DB_PASSWORD` | логическая база `devices_read` в Proxy | `.env.example`; ADR-0004 |
| `DEVICES_READ_DB_POOL_CONNECTION_TIMEOUT_MS`, `DEVICES_READ_DB_INIT_FAIL_TIMEOUT_MS` | тайм-аут получения соединения из пула (мс) и тайм-аут проверки при старте пула (`-1` — не ждать и не падать при старте) | `.env.example` |
| `SHARD_READER_PASSWORD` | пароль роли `device_reader` на шардах и реплике | `.env.example`; ADR-0004 |
| `KEYCLOAK_REALM`, `KEYCLOAK_ISSUER_URI`, `KEYCLOAK_JWK_SET_URI` | realm, `iss` токенов и адрес ключей подписи | `.env.example`; ADR-0007 |
| `DEVICE_SERVICE_AUDIENCE`, `JWT_CLOCK_SKEW` | аудитория токена; допустимое расхождение часов | `.env.example`; ADR-0007 |
| `KEYCLOAK_JWK_CONNECT_TIMEOUT`, `KEYCLOAK_JWK_READ_TIMEOUT` | тайм-ауты запроса ключей подписи | `.env.example` |
| `DEVICE_SERVICE_CONSUMER_SECRET`, `DEVICE_SERVICE_READER_SECRET` | секреты клиентов realm | `.env.example` (заглушки); раздел 22.2 |
| `REDIS_SENTINEL_MASTER`, `REDIS_SENTINEL_NODES` | имя основного узла и узлы Sentinel для всех клиентов Redis | `.env.example`; ADR-0008 |
| `REDIS_MASTER_IP`, `REDIS_REPLICA_IP`, `REDIS_SENTINEL_1_IP`, `REDIS_SENTINEL_2_IP`, `REDIS_SENTINEL_3_IP`, `REDIS_SENTINEL_IPS` | статические адреса узлов Redis и Sentinel в `iot-net` | `.env.example`; ADR-0008; раздел 22.6 |
| `REDIS_MAXMEMORY` | предел памяти узла Redis (вытеснение только ключей с TTL) | `.env.example`; ADR-0008 |
| `IOT_NET_SUBNET` | подсеть сети `iot-net` (свободная `/24`) | `.env.example`; раздел 22.6 |
| `IOT_NET_IP_RANGE` | диапазон динамических адресов контейнеров (верхняя половина подсети: `/25`); статические адреса Redis и Sentinel остаются в нижней | `.env.example` |
| `KAFKA_DEVICES_RETENTION_MS` | `retention.ms` темы `devices` без сжатия (`2592000000`) | `.env.example`; ADR-0011; раздел 5 |
| `DEVICE_CACHE_FLOOR_TTL` | срок ключа порога версии в кэше (`24h`, больше `DEVICE_CACHE_TTL`) | `.env.example`; ADR-0003; разделы 11, 19 |
| `DEVICES_CONSUMER_METADATA_MAX_AGE_MS` | обновление метаданных потребителя `devices` (`60000` мс): срок, за который работающая группа замечает добавленный раздел | `.env.example`; ADR-0011; раздел 5 |

Изменены значения: `KEYCLOAK_VERSION` — `26.0.8`; `SHARD_EXPORTER_PASSWORD` — заглушка с пробелом (ломала DSN экспортёра) заменена на `change_me_exporter`.

Инвариант: `KAFKA_PRODUCER_MAX_BLOCK_MS` ≤ `DEVICE_COMMAND_SEND_TIMEOUT`. Иначе продюсер может ждать метаданные Kafka дольше срока ожидания подтверждения, и `503 COMMAND_NOT_ACCEPTED` придёт позже `DEVICE_COMMAND_SEND_TIMEOUT`. В `.env.example` сейчас `KAFKA_PRODUCER_MAX_BLOCK_MS=5000` и `DEVICE_COMMAND_SEND_TIMEOUT=5s` — инвариант соблюдён.

Второй инвариант: `SCHEMA_REGISTRY_HTTP_CONNECT_TIMEOUT_MS` + `SCHEMA_REGISTRY_HTTP_READ_TIMEOUT_MS` (при `SCHEMA_REGISTRY_MAX_RETRIES=0`) < `DEVICE_COMMAND_SEND_TIMEOUT`. Первая команда экземпляра запрашивает у Schema Registry id схемы до передачи сообщения в Kafka, и срок `DEVICE_COMMAND_SEND_TIMEOUT` на этот запрос не действует; с настройками клиента по умолчанию (60 с, 60 с, 3 повтора) ответа не было и через 20 с (`ItSchemaRegistryDownTest` до правки). Дальше id схемы берётся из кэша. Сейчас `1000` + `2000` мс < 5 с.

Инварианты проверяют каждое ожидание отдельно. Если при первой команде экземпляра метаданные Kafka приходят почти через `KAFKA_PRODUCER_MAX_BLOCK_MS`, а затем медленно отвечает Schema Registry, ожидания складываются: `503` придёт позже `DEVICE_COMMAND_SEND_TIMEOUT` (с текущими значениями — до 5 + 3 с). Это известное ограничение: оба сбоя должны совпасть на первой команде после старта.

### 22.5 Цели make

| Цель | Что делает |
|---|---|
| `make ds-test` | unit-тесты device-service (Docker не нужен) |
| `make ds-it` | интеграционные тесты (Testcontainers, нужен Docker) |
| `make ds-coverage` | все тесты, порог покрытия, HTML-отчёт |
| `make ds-quick-check` | проверка поднятого стенда (`services/device-service/scripts/quick-check.sh`) |
| `E2E_NEXUS_ACCEPT_EULA=true ./gradlew :services:device-service:e2eTest` | сквозной тест `ItEndToEndTest`: Testcontainers поднимает полный стенд (проект `iot-e2e`) из общего Compose-файла, затем POST → PUT → DELETE с чтением на другой реплике, изменение видно за ≤ 5 с. В `check` не входит. Перед запуском: `make down` (фиксированные имена и порты), образы собраны (`make up`), нужен JDK 25 и Docker Compose v2; `E2E_NEXUS_ACCEPT_EULA=true` — принятие лицензии одноразового Nexus теста |
| `make ds-client-check` | сборка и тесты клиента `device-service-client`, без публикации |
| `make ds-client-release` | публикация клиента в Nexus; необратимо |
| `make redis-cli` | `redis-cli` к текущему основному узлу (адрес у Sentinel) |
| `make dcs-quick-check` | проверка device-collector-service (раздел 19.8) |

### 22.6 Эксплуатация Redis и Proxy

* **Redis (ADR-0008).** Основной узел выбирает Sentinel (кворум 2); клиенты узнают его адрес у Sentinel и переподключаются без перезапуска сервисов. Репликация асинхронная: при переключении последние записи могут потеряться — для кэша это промах, для аренды outbox — повторная аренда. После переключения узлы Redis **не пересоздавать**: роль узла при старте он спрашивает у Sentinel (`infrastructure/config/redis/redis-entrypoint.sh`).
* **Proxy (ADR-0004).** При запуске Proxy подключается ко всем источникам обеих логических баз, поэтому не стартует, если реплика шарда недоступна. Правило эксплуатации: при неисправной реплике **не перезапускать Proxy**; сначала вернуть реплику (`make replication-status`). Пока Proxy работает, остановка реплики не задевает запись; чтение по её шарду даёт `503 READ_MODEL_UNAVAILABLE`.
* **Сеть `iot-net` (обновление с предыдущей версии).** Подсеть и статические адреса Redis и Sentinel задаёт `IOT_NET_SUBNET`; существующую сеть Compose не пересоздаёт. При первом обновлении:

  ```bash
  make down                    # останавливает контейнеры всех профилей; тома сохраняются
  docker network rm iot-net
  make up
  ```

  Тома не удаляются. `make clean` и `docker compose down -v` для этого не нужны. Подсеть `IOT_NET_SUBNET` не должна пересекаться с сетями хоста.

### 22.7 Типовые проблемы

| Симптом | Что проверить |
|---|---|
| 401 с токеном от `device-service-consumer` | `iss` не совпадает с `KEYCLOAK_ISSUER_URI`: токен брать с хоста по `localhost:${KEYCLOAK_PORT}` (раздел 22.2); срок токена истёк — получить новый |
| 403 `SERVICE_TOKEN_REQUIRED` | токен пользовательский; нужен client credentials |
| 403 `FORBIDDEN` на POST / PUT / DELETE | клиент `device-service-reader` — для записи нужен `device-service-consumer` |
| 503 `COMMAND_NOT_ACCEPTED` | Kafka или Schema Registry не отвечают: `make logs S=device-service`, `make health`; повтор безопасен |
| 503 `READ_MODEL_UNAVAILABLE` | Proxy или реплика шарда: `make replication-status`, `make logs S=shardingsphere-proxy` |
| команда не видна в `GET` долго | `make logs S=device-collector-service`; `make dcs-quick-check` |
| контейнер не `healthy` | `make logs S=device-service`; healthcheck — liveness на management-порту |

Метрики: `device_commands_*` и `device_cache_*` (без `deviceId` в метках) — job `device-service` (собирает Alloy, ADR-0012) в Mimir и дашборд «IoT Platform — device-service» (`infrastructure/config/grafana/dashboards/device-service.json`).

Окружение платформы (C4, Postgres/Camunda/MinIO) описано в истории Git и в профиле `platform`.

### 22.8 Известные ограничения

* **Keycloak по HTTP, `sslRequired: none`.** Стенд локальный (одна машина или доверенная сеть, HTTP, без сертификата), поэтому
  в `infrastructure/config/keycloak/iot-platform-realm.json` задано `"sslRequired": "none"`. По умолчанию (`external`)
  Keycloak пропускает HTTP только с частных адресов, а адрес, с которого Docker доставляет запрос с хоста в контейнер, от
  проекта не зависит (Docker Desktop, VPN) — отсюда `403 HTTPS required`. Интеграционные тесты переводят в `none` и realm
  `master` (`kcadm.sh update realms/master -s sslRequired=NONE`; он нужен только им для административного токена), и
  realm, который создают сами. Нелокальному развёртыванию нужны сертификат и `external`.

* **Коды ошибок для 405, 406, 415 и неизвестного пути.** Эти ответы отдаются с кодом `VALIDATION_FAILED`, хотя в контракте для них кода нет. Решение сознательное: контракт OpenAPI не меняется, клиенты получают Problem Details с известным кодом. Если понадобится отдельный код, сначала меняется контракт (и клиент `device-service-client`).
* **`deviceId` с пробелом или `/` из событий роутера.** device-collector-service принимает любой непустой `deviceId` до 128 символов, а device-service — только без пробелов и `/` (шаблон контракта; `/` ломает путь `/api/v1/devices/{deviceId}`). Такое устройство есть в реестре, но `GET`, `PUT` и `DELETE` отвечают на него `400 VALIDATION_FAILED`, создать его через `POST` тоже нельзя (ADR-0006).

## 23. Ошибки платформы: failed-events, архив в MinIO и копии баз

Необработанные сообщения обоих сборщиков идут в одну тему `failed-events`; **failed-events-processor** пишет каждую запись
отдельным JSON-объектом в бакет `failed-events` MinIO. Через полгода объект находят по дню, сервису, коду ошибки,
`traceId` и `deviceId`. В тот же MinIO складываются данные наблюдаемости (Mimir, Loki, Tempo) и копии баз.
Критерии приёмки — в [Definition of Done](docs/definition-of-done.md), диаграммы —
`diagrams/component-failed-events-processor.mmd`, `diagrams/fep-error-to-minio-sequence.mmd` (раздел 17).

### 23.1 Путь ошибки

```
событие / DeviceInfo → events-collector-service, device-collector-service
        │ ошибка (не Avro, невалидно, хранилище недоступно после N попыток)
        ▼
DefaultErrorHandler → FailedEventRecoverer → [failed-events] (FailedEvent, Avro, acks=all) → смещение исходной темы
        ▼
failed-events-processor → PutObject If-None-Match: * → MinIO, бакет failed-events → смещение failed-events
```

* Публикует `FailedEvent` только обработчик ошибок сборщика (`DefaultErrorHandler` и `FailedEventRecoverer`); бизнес-сервис
  в этом не участвует. Смещение исходной темы подтверждается **после ответа брокера**. Тема `failed-events` недоступна —
  смещение не подтверждается, сообщение обрабатывается снова и не теряется.
* **Исходные байты.** `FailedEvent` всегда несёт байты `key` и `value`, как пришли в Kafka. До разбора Avro их сохраняет
  `RawKeepingDeserializer` в заголовках `x-raw-key` и `x-raw-value`; пересериализация разобранного объекта байты бы
  изменила (например, идентификатор схемы).
* **Schema Registry недоступен** — это сбой инфраструктуры, а не сообщения: `FailedEvent` не создаётся, чтение повторяется.
* Ключ сообщения в теме — `<тема>-<раздел>-<смещение>` исходного сообщения. Тема `failed-events`: 3 раздела, `cleanup.policy=delete`,
  срок хранения 14 суток (`KAFKA_FAILED_EVENTS_RETENTION_MS`): процессор, простоявший дольше, теряет необработанные записи.

Контракт — `avros/avro/failed-event.avsc` (версия 1.5.0, subject `failed-events-value`, совместимость `FULL_TRANSITIVE`). С 1.5.0 поле `headerList` — все заголовки исходного сообщения по порядку, с повторами и значениями `null`, без служебных (`spring*`, `kafka_*`, `x-raw-key`, `x-raw-value`). Поле `headers` (map) оставлено для читателей 1.4.0: по одному значению на имя, без `null`. Запись 1.4.0 читается схемой 1.5.0 (`headerList` = `null`), запись 1.5.0 — схемой 1.4.0 (поле `headerList` игнорируется).
Коды ошибок (`ErrorCode`; новый символ добавляется в конец списка, старый читатель получает `UNKNOWN`):

| Код | Тип | Когда |
|---|---|---|
| `DESERIALIZATION_FAILED` | `PERMANENT` | мусор, ключ не строгий UTF-8, чужой тип Avro, схема не найдена (404) |
| `VALIDATION_FAILED` | `PERMANENT` | сообщение разобрано, но не проходит проверку |
| `STORAGE_UNAVAILABLE` | `TRANSIENT` | ClickHouse или шард PostgreSQL недоступны, попытки исчерпаны |
| `PROCESSING_FAILED` | `TRANSIENT` | непредвиденная ошибка, попытки исчерпаны |
| `UNKNOWN` | — | значение новее схемы читателя |

### 23.2 Объект в MinIO

* **Ключ:** `<yyyy>/<MM>/<dd>/failed-events-<раздел>-<смещение>.json`. Раздел и смещение — записи в `failed-events`, дата — её
  время в UTC. Ключ один для читаемой и нечитаемой записи и не меняется при повторной доставке (ADR-0014).
* **Запись:** `PutObject` с `If-None-Match: *`. Ответ 412 значит «объект уже есть»: запись считается обработанной, смещение
  подтверждается, версия не создаётся. HEAD перед PUT не используется — между двумя экземплярами это гонка.
* **JSON** (`schemaVersion: 2`) содержит все поля `FailedEvent`: время — ISO-8601 UTC, `key` и `value` — base64 исходных байтов,
  отсутствующее — `null`; `headers` — массив `{"name", "value"}` в порядке записи, с повторами; `value` — base64 или `null`
  (заголовок без значения). Объекты `schemaVersion: 1` (заголовки объектом «имя → base64») из прежних записей остаются
  в бакете до срока, их читает `Replay.java`; блок `archive` — раздел, смещение и время записи в `failed-events` и момент архивации. Пример — `docs/screenshots/failed-events-object-example.json`.
* **Метаданные объекта** (поиск без чтения тела): `x-amz-meta-error-code`, `-source-service`, `-source-topic`, `-trace-id`
  и `-device-id` (если есть).
* **Нечитаемая запись самой `failed-events`** (мусор, схема не найдена): в теле `kind = unreadable`, base64 ключа, значения и
  заголовков, причина; метаданные — только `x-amz-meta-kind: unreadable`. Ключ тот же. Схема недоступна временно — запись не
  архивируется как нечитаемая, а повторяется.
* **Ограничение.** Если сборщик опубликовал `FailedEvent`, упал до подтверждения исходного смещения и опубликовал то же
  исходное сообщение ещё раз, получится второй объект (у второй записи другие раздел и смещение). Это цена единого ключа без
  координат исходного сообщения; записана в ADR-0014.

### 23.3 Запуск

```bash
cp .env.example .env                          # пароли change_me_* заменить своими
make up                                       # базовый стенд: Kafka и kafka-init, MinIO и minio-init, сборщики, процессор, backup-runner
make up PROFILES=observability                # плюс Mimir, Loki, Tempo, Alloy, Grafana
docker compose -f infrastructure/docker-compose.yaml ps       # все healthy, minio-init — exited (0)
make minio-check                              # права учёток, сроки ILM, Object Lock, условная запись
```

Консоль MinIO — http://localhost:9001 (`MINIO_CONSOLE_PORT`), S3 API — порт `MINIO_API_PORT` (9000); вход — `MINIO_ROOT_USER`
и `MINIO_ROOT_PASSWORD` из `.env`. Порт процессора — из диапазона `FAILED_EVENTS_PROCESSOR_PORTS`:
`docker compose -f infrastructure/docker-compose.yaml port failed-events-processor 8080`. Алиас `mc` внутри контейнера MinIO
(ключи берутся из его окружения и в историю команд не попадают):

```bash
docker compose -f infrastructure/docker-compose.yaml exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"'
```

Параметры процессора (значения по умолчанию — `.env.example`; пароль учётки `failed-events-processor` в документах не приводится):

| Переменная | Назначение | По умолчанию |
|---|---|---|
| `FAILED_EVENTS_BUCKET` | бакет объектов ошибок | `failed-events` |
| `FAILED_EVENTS_S3_ENDPOINT`, `FAILED_EVENTS_S3_REGION` | адрес и регион S3 | `http://minio:9000`, `us-east-1` |
| `FAILED_EVENTS_S3_ACCESS_KEY`, `FAILED_EVENTS_S3_SECRET_KEY` | учётка процессора: `PutObject` и `GetObject` на `failed-events/*`, без `ListBucket` | — |
| `FAILED_EVENTS_S3_CONNECT_TIMEOUT`, `FAILED_EVENTS_S3_API_CALL_TIMEOUT`, `FAILED_EVENTS_S3_API_CALL_ATTEMPT_TIMEOUT` | тайм-ауты SDK: соединение, вызов, попытка вызова | `2s`, `8s`, `4s` |
| `FAILED_EVENTS_MAX_POLL_INTERVAL_MS` | срок опроса темы; больше срока вызова S3, иначе потребитель выпадет из группы | `30000` |
| `FAILED_EVENTS_RETRY_INITIAL_INTERVAL`, `FAILED_EVENTS_RETRY_MAX_INTERVAL`, `FAILED_EVENTS_RETRY_MULTIPLIER` | повтор записи при недоступном MinIO: пауза, предел, рост (без лимита попыток) | `500ms`, `10s`, `2.0` |
| `FAILED_EVENTS_SCHEMA_REGISTRY_CONNECT_TIMEOUT_MS`, `FAILED_EVENTS_SCHEMA_REGISTRY_READ_TIMEOUT_MS`, `FAILED_EVENTS_SCHEMA_REGISTRY_MAX_RETRIES` | клиент Schema Registry процессора: тайм-аут соединения, тайм-аут чтения, число повторов клиента | `1000`, `5000`, `0` |
| `FAILED_EVENTS_CONSUMER_GROUP`, `FAILED_EVENTS_PROCESSOR_PORTS` | группа и диапазон портов | `failed-events-processor`, `8110-8112` |

### 23.4 Как вызвать ошибку и найти объект

```bash
make fep-quick-check      # невалидное событие в events с traceparent, невалидный DeviceInfo в devices, мусор в events
```

Скрипт ждёт по объекту на каждое сообщение и проверяет `base64(key)`, для мусора — `base64(value)`, для первого — `traceId`.
Вручную — мусор в `events` (консольный продюсер Kafka внутри контейнера):

```bash
echo 'key-1|not-avro' | docker compose -f infrastructure/docker-compose.yaml exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic events \
  --property parse.key=true --property key.separator='|'
```

Поиск через полгода (`mc` из раздела 23.3; листинг у учётки процессора запрещён, нужны ключи root):

```bash
mc ls --recursive local/failed-events/<yyyy>/<MM>/<dd>/                          # день — по префиксу ключа
mc find local/failed-events --metadata "error-code=VALIDATION_FAILED"            # код ошибки
mc find local/failed-events --metadata "source-service=events-collector-service" # сервис
mc find local/failed-events --metadata "trace-id=<traceId>"                      # трасса из письма поддержки
mc find local/failed-events --metadata "device-id=<deviceId>"                    # устройство
mc cat local/failed-events/<ключ объекта>                                        # сам объект
```

Ключи метаданных — без префикса `x-amz-meta-`. По `traceId` же находятся трасса в Tempo (Grafana → Explore → Tempo) и логи
сборщика и процессора в Loki (`{service="failed-events-processor"} |= "<traceId>"`).

**Вернуть объект в исходную тему** (дополнительная часть, ADR-0019): `make failed-replay KEY=<ключ объекта>`, например `KEY=2026/11/23/failed-events-0-113.json`.
Команда читает объект, декодирует из base64 `key`, `value` и заголовки и публикует их в `sourceTopic` без пересериализации (байты те же, `traceparent` и прочие заголовки
сохранены, раздел выбирает ключ; заголовки — в порядке массива, с повторами, заголовок без значения — как есть; объект `schemaVersion: 1` — по объекту «имя → base64»), добавляя заголовок `x-replayed-from` с ключом объекта; объект в MinIO остаётся. Возврат точечный: одна команда — одно сообщение,
повторный запуск публикует его ещё раз. Пока причина ошибки не устранена, сообщение снова попадёт в `failed-events`. Коды выхода: 0 — возвращено; 1 — неверные
аргументы или ошибка публикации; 2 — объекта нет; 3 — нечитаемая запись (`kind = unreadable`): исходного сообщения в ней нет. Работает на поднятом стенде,
запускать только на своём проекте Compose: сообщение уходит в настоящую тему. Проверка — `make failed-replay-test` (временная тема и служебные объекты, затем уборка).

### 23.5 Бакеты, сроки и права

Бакеты создаёт `minio-init` (`infrastructure/init/minio/init.sh`); политики — `infrastructure/config/minio/policies/`, сроки —
`infrastructure/config/minio/ilm/`. Бакетный срок больше срока самой системы: удаляет система, ILM — страховка.

| Бакет | Что | Срок бакета (ILM) | Учётка |
|---|---|---|---|
| `failed-events` | объекты ошибок; создан с Object Lock (включается только при создании бакета), режим GOVERNANCE по умолчанию на `FAILED_EVENTS_LOCK_DAYS` суток | 180 суток (`MINIO_EXPIRE_FAILED_EVENTS_DAYS`); прежние версии — через `MINIO_EXPIRE_FAILED_EVENTS_NONCURRENT_DAYS` суток после того, как стали прежними (не раньше конца блокировки); пометка удаления без версий — сразу (правила ILM: `Expiration.Days`, `NoncurrentVersionExpiration`, `ExpiredObjectDeleteMarker`) | `failed-events-processor`: `PutObject`, `GetObject` на `failed-events/*` |
| `mimir-blocks` | блоки метрик Mimir | 380 суток (Mimir — 365) | `mimir` — свой бакет |
| `loki-chunks` | чанки и индекс Loki | 100 суток (Loki — 90) | `loki` — свой бакет |
| `tempo-traces` | блоки трейсов Tempo | 21 сутки (Tempo — 14) | `tempo` — свой бакет |
| `backups` | копии баз: префиксы `postgres/` и `clickhouse/` | 30 суток (`MINIO_EXPIRE_BACKUPS_DAYS`) | `backup-postgres`, `backup-clickhouse` — только свой префикс |

Учётка к чужому бакету или префиксу получает 403 (проверяет `make minio-check`). Образ — `pgsty/minio` с закреплённым тегом
(ADR-0015); бакет `failed-events`, созданный раньше без Object Lock, `minio-init` не переделывает и сообщает об этом.

**Запрет удаления (ADR-0019).** Каждый новый объект `failed-events` защищён режимом GOVERNANCE на `FAILED_EVENTS_LOCK_DAYS` суток (по умолчанию 180, как срок ILM):
версию не удалит ни процессор (у него нет права), ни администратор без обхода режима. Администратор снимает защиту осознанно:
`mc rm --bypass --version-id <id> local/failed-events/<ключ>`. Правило применяется к объектам, записанным после его включения (`minio-init` задаёт его при каждом
запуске); проверка — `make minio-check`.

### 23.6 Копии баз и восстановление

Контейнер `backup-runner` (cron, `BACKUP_SCHEDULE`, по умолчанию `0 3 * * *`, UTC) снимает копии шардов PostgreSQL с реплик
(`pg_dump`, позиции группы `device-collector` по каждому разделу `devices` пишутся в `manifest.txt` до копии) и базы ClickHouse
(`BACKUP DATABASE … TO S3`, ключи — из named collection окружения, в тексте запроса их нет). Вручную: `make backup` (сбой одной копии
не отменяет другую), метки — `make backup-list`.

1. `make backup-list` — метки копий в MinIO.
2. PostgreSQL: `make shard-restore FROM=minio BACKUP=<метка> CONFIRM=yes` — **удаляет данные шардов**, скачивает копии, проверяет
   контрольные суммы, останавливает device-collector-service и Proxy, восстанавливает шарды, возвращает смещения группы к
   manifest, запускает Proxy.
3. ClickHouse: `make clickhouse-restore BACKUP=<метка>` (`CONFIRM=yes` — заменить существующую базу).
4. Проверка: `make dcs-quick-check` и сравнение чисел устройств и строк с manifest. Целиком цикл «копия → удаление → восстановление»
   — `make backup-check CONFIRM=yes` (удаляет данные своего проекта Compose).

Копия — состояние на момент снимка (не PITR); события после неё из Kafka перечитываются по возвращённым смещениям, если они
ещё не вышли за срок хранения темы (раздел 5).

### 23.7 Ограничения

* MinIO — одна нода: потеря тома значит потерю объектов и копий стенда; защита — только копии. Это учебный стенд, не отказоустойчивое хранилище.
* `pg_dump` — логическая копия, не восстановление на момент времени; потеря данных между копиями возможна.
* Поиск через `mc find --metadata` перебирает объекты; скорость на объёме за полгода не измерялась.
* Повторная публикация сборщиком одного исходного сообщения даёт второй объект (раздел 23.2).
* `make clean` и `docker compose down -v` удаляют тома вместе с архивом ошибок и копиями; `make down` тома оставляет.
* Возврат объекта (`make failed-replay`) точечный и повторяемый: защиты от повторной публикации нет, ответственность — у оператора. Каскад обработчиков не берётся (ADR-0019).
* Режим GOVERNANCE защищает объекты, записанные после включения правила, и снимается администратором (`--bypass`); что произойдёт на границе срока при совпадающих
  ILM и блокировке (180 суток), не проверялось.

### 23.8 Чем реализация отличается от иллюстративных примеров исходной постановки

Примеры в постановке — иллюстрации, а не требования. Ниже — расхождения, выявленные при проверке прототипов, и принятые решения.

| Пример в постановке | Что в нём неверно | Как сделано |
|---|---|---|
| Ключ объекта из координат `failed-events` и даты записи | у нечитаемой записи нет координат исходного сообщения | единый ключ из раздела, смещения и времени записи `failed-events` для обеих веток (ADR-0014) |
| Recoverer берёт байты из `DeserializationException` | для разобранного, но невалидного сообщения исходных байт нет, пересериализация их меняет | байты сохраняются до разбора Avro в `x-raw-key` и `x-raw-value` |
| `new ExponentialBackOffWithMaxRetries(retry.maxAttempts())` | повторов на один больше, чем попыток | `maxAttempts − 1` |
| `jsonMapper.toJson(record.value())` по Avro `SpecificRecord` | в JSON попадают служебные поля и `ByteBuffer` | явный документ с base64 |
| Повтор записи в S3 «sleep в потоке» | без тайм-аута вызова потребитель выпадает из группы | тайм-ауты SDK короче интервала опроса, пауза — средствами контейнера |
| Mimir: порт и `endpoint: minio:900…` из примера | порт по умолчанию 8080, объекты в корне бакета принимаются за тенантов | порт 8080, префикс `blocks` |
| Loki `flush_on_shutdown`, glob в Alloy | в Loki 3.1.1 параметра нет, glob без `local.file_match` не работает | другой способ сбора логов через Docker API |
| Один бакет `backups` | не даёт «учётка только к своему бакету» | политики по префиксам `postgres/` и `clickhouse/` |
| ILM для Mimir, Loki, Tempo «с запасом или не ставят» | постановка требует срок в каждом бакете | срок задан в каждом, с запасом к сроку самой системы |
| `BACKUP … TO S3(…, 'key', 'secret')` | ключи в тексте запроса | named collection из окружения |
| Версионирование и «перезапись тем же содержимым» | новая версия на каждый повтор | условная запись `If-None-Match: *` |

### 23.9 Тесты

* failed-events-processor: unit — `ArchiveKeyTest`, `ArchiveServiceTest`, `FailedEventListenerTest`, `UnreadableRecorderTest`,
  `S3FailedEventArchiveTest`, `FailedEventContractTest`, `FailedEventsErrorHandlerTest`, `KafkaConfigTest`,
  `FailedEventsProcessorConfigTest`, `MetricsFacadeTest`, `ArchitectureTest`; интеграционные (Testcontainers: Kafka, Schema Registry,
  MinIO) — `ItFailedEventsProcessorTest` (полный JSON, байты `value` побайтно), `ItFailedEventsOutageTest` (MinIO и Schema Registry
  на паузе дольше `max.poll.interval`: группа стабильна, объект появляется после снятия паузы), `ItFailedEventsRestartTest`
  (перечитывание темы не создаёт новых версий), `ItFailedEventsTraceTest` (`s3.put-object` — дочерний спан слушателя).
* Путь «сборщик → объект» — `ItFailedEventToObjectTest` в events-collector-service и device-collector-service.
* Возврат объекта: `make failed-replay-test` (`scripts/replay-test.sh`): байты `key` и `value` с `0x00`, `0x0a`, `0xff`, заголовки, `x-replayed-from`, повтор,
  неизвестный ключ (код 2), нечитаемая запись (код 3). Запрет удаления — в `make minio-check` (96 проверок).
* Числа последнего прогона `check`: unit — 63, интеграционные — 10, покрытие строк — 97,3 %.
* `./gradlew :services:failed-events-processor:check` — все тесты и порог покрытия 70 %; `make fep-quick-check` — проверка
  поднятого стенда.

## 24. Управление роутерами (router-manager)

Сервис команд роутерам. Администратор (сервисный токен Keycloak) создаёт команду — `REBOOT` или `UPDATE_AGENT` — по gRPC.
Роутер сам забирает её опросом `PollCommand` (или держит серверный поток `WatchCommands`, раздел 24.11), выполняет и сообщает
результат `ReportResult`. Команды хранятся в базе
`iot_commands` на общем PostgreSQL (своя роль — имя из `ROUTER_MANAGER_DB_USER`, ADR-0026). Два экземпляра сервиса работают без общего
состояния. Опрос без команды отвечает из негативного кэша в Redis платформы, без запроса в базу. Если роутер не ответил
за `ROUTER_COMMAND_SENT_TIMEOUT` после выдачи, команда переводится в FAILED (`TIMEOUT`), и в Grafana срабатывает оповещение
`RouterManagerCommandStuck` с её `command_id`. Сервис заменяет плановый Command Service (ADR-0020).

Контракт — проект `protos` (`protos/proto/iotplatform/router/v1/router_manager.proto`), публикуется в Nexus с явной версией
`PROTOS_VERSION`. Go-код сервиса и эмулятора генерируется при сборке и в Git не попадает (ADR-0024). Сервис и эмулятор — один
Go-модуль `services/router-manager`, два образа.

### 24.1 Схема

* `diagrams/component-router-manager.mmd` — компоненты router-manager, PostgreSQL, Redis, Keycloak, Alloy;
* `diagrams/rm-create-command-sequence.mmd` — создание команды: запись в базу, затем поколение и сброс «нет команды» в Redis;
* `diagrams/rm-poll-empty-sequence.mmd` — опрос без команды: ответ из кэша, запроса в базу нет;
* `diagrams/rm-poll-command-sequence.mmd` — выдача команды роутеру и его ответ;
* `diagrams/rm-watch-commands-sequence.mmd` — потоковая выдача `WatchCommands`: открытие потока, сигнал Redis Pub/Sub, резервная проверка, срок жизни потока;
* `diagrams/rm-stuck-command-sequence.mmd` — зависшая команда: FAILED (`TIMEOUT`), событие в журнал, оповещение;
* `diagrams/context.mmd`, `diagrams/containers.mmd` — router-manager и эмулятор в платформе; PNG рядом с каждым `.mmd`.

### 24.2 Запуск с нуля

Нужны Docker (Compose v2) и памяти — как для базового стенда (раздел 10). Go собирается и тестируется в контейнере
`golang:1.26.11-bookworm`, образы router-manager и эмулятора собираются локально.

```bash
cp .env.example .env              # заменить change_me_*, ROUTER_AUTH_KEYS и секреты клиентов Keycloak
make nexus-up                     # Nexus нужен проверке protos: сверка с последним релизом в maven-releases
make protos-check                 # buf lint и buf breaking, без публикации
make protos-up                    # публикация protos в Nexus вручную (make up её не запускает)
make up PROFILES=observability    # базовый стенд и наблюдаемость
make rm-emulator-up               # эмулятор роутеров, профиль emulator
make rm-quick-check               # сквозная проверка (см. ниже)
make obs-check                    # источники Grafana и запросы панелей
```

* **Публикация protos необратима.** `make up` не запускает `protos-up`: перед первым запуском на чистом Nexus опубликуйте протосы явно (`make protos-up`). Версия `PROTOS_VERSION` уходит в Nexus один раз.
  Повтор с тем же содержимым ничего не меняет; другое содержимое под той же версией отклоняется. Новые правки контракта —
  только новой версией. До публикации проверьте `make protos-check`.
* Что поднимает `make up` для этого сервиса: `postgres` (теперь без профиля `platform`), `router-manager-db-init` (база
  `iot_commands`, роль `ROUTER_MANAGER_DB_USER`, пароль роли задаётся при каждом запуске), `db-migrator-router-manager` (миграции
  `V1__router_commands.sql` и `V2__router_auth_replay_mode.sql` — отдельно от миграций шардов; имя роли в `GRANT` подставляется
  из `ROUTER_MANAGER_DB_USER` через плейсхолдер Flyway `router_manager_role`, в SQL литерала нет), `router-manager` ×2 (порты хоста — из диапазона
  `ROUTER_MANAGER_PORTS`; готовность — подкоманда `healthcheck`).
* `make rm-emulator-up` — эмулятор (`router-emulator`); без него `rm-quick-check` не пройдёт.
* Профиль `observability` добавляет Alloy (метрики и логи `router-manager`, `router-emulator`, трассы OTLP) и Grafana:
  * панель — Grafana → Dashboards → «IoT Platform — router-manager» (uid `router-manager`);
  * оповещение — Grafana → Alerting → Alert rules → папка «IoT Platform», правило `RouterManagerCommandStuck`: на каждую
    зависшую команду свой экземпляр с меткой `command_id` в состоянии Alerting. Рассылки нет: политика с интервалом
    тишины «всегда» (R19), ошибок отправки в журнале Grafana нет;
  * трасса опроса — Grafana → Explore → Tempo, сервис `router-manager`: дерево gRPC-сервера, Redis и PostgreSQL.

`make rm-quick-check` (`services/router-manager/scripts/quick-check.sh`) с хоста проверяет: оба экземпляра `healthy`; токен
`router-manager-consumer`; команда роутеру эмулятора доходит до SUCCESS или FAILED (`ROUTER_FAILED`); команда молчащему роутеру
выдана (SENT), затем переведена в FAILED (`TIMEOUT`); для неё есть экземпляр оповещения в API Grafana; вызов без токена даёт
`Unauthenticated`.

### 24.3 Вызовы gRPC (grpcurl)

Примеры идут из сети `iot-net` образом `fullstorydev/grpcurl:v1.9.3`, как в `quick-check.sh`: внутри сети экземпляры
адресуются `router-manager:9090`. С хоста порт экземпляра берётся командой (не числом; `--index 2` — второй экземпляр):

```bash
docker compose --env-file .env -f infrastructure/docker-compose.yaml port --index 1 router-manager 9090
```

Вызов метода из сети стенда (объявите один раз в shell; `ROUTER_GRPC_REFLECTION=true` на стенде, поэтому `rmgrpc list` работает):

```bash
rmgrpc() {
  local method="$1"; shift
  docker run --rm --network iot-net fullstorydev/grpcurl:v1.9.3 -plaintext "$@" router-manager:9090 "$method"
}
```

Сервисный токен `router-manager-consumer` (client credentials; секрет читается из `.env` и не печатается; в переменных
остаётся только в текущем shell):

```bash
export $(grep -E '^(KEYCLOAK_REALM|ROUTER_MANAGER_CONSUMER_SECRET)=' .env | xargs)
KC_PORT=$(docker compose --env-file .env -f infrastructure/docker-compose.yaml port keycloak 8080 | sed 's/.*://')
TOKEN=$(curl -s -K - <<CFG | sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p'
url = "http://localhost:${KC_PORT}/realms/${KEYCLOAK_REALM}/protocol/openid-connect/token"
data = "grant_type=client_credentials"
data = "client_id=router-manager-consumer"
data-urlencode = "client_secret=${ROUTER_MANAGER_CONSUMER_SECRET}"
CFG
)
AUTH=(-H "authorization: Bearer ${TOKEN}")
```

Методы роутера (`RouterAgentService`) принимают только подписанные запросы (ADR-0023). Подпись печатает эмулятор
(`router-emulator sign`) с новым nonce, поэтому **каждый вызов подписывается заново**: повтор принятой подписи даёт
`Unauthenticated`. Тело в `-d` должно совпадать с тем, что подписано. Демонстрационный роутер `demo-router-1` не входит
во флот эмулятора, поэтому не мешает ему.

```bash
# CreateCommand (роль commands.write): REBOOT для demo-router-1; ответ — command и created = true
CMD=$(rmgrpc iotplatform.router.v1.RouterAdminService/CreateCommand "${AUTH[@]}" \
  -d '{"router_id":"demo-router-1","type":"COMMAND_TYPE_REBOOT","request_id":"demo-1"}' \
  | sed -n 's/.*"commandId": *"\([^"]*\)".*/\1/p' | head -1)

# GetCommand (роль commands.read): статус NEW
rmgrpc iotplatform.router.v1.RouterAdminService/GetCommand "${AUTH[@]}" -d "{\"command_id\":\"${CMD}\"}"

# PollCommand (подпись роутера demo-router-1): команда переходит в SENT, в ответе command и more_pending
SIGN=()
while IFS= read -r line; do SIGN+=(-H "$line"); done < <(
  docker compose --env-file .env -f infrastructure/docker-compose.yaml --profile emulator \
    run --rm -T --no-deps router-emulator sign demo-router-1 PollCommand < /dev/null \
  | sed -n "s/^-H '\(.*\)'\$/\1/p")
rmgrpc iotplatform.router.v1.RouterAgentService/PollCommand "${SIGN[@]}" -d '{}'

# ReportResult (подпись роутера, новая подпись): исход SUCCESS; ответ — status SUCCESS и applied = true
SIGN=()
while IFS= read -r line; do SIGN+=(-H "$line"); done < <(
  docker compose --env-file .env -f infrastructure/docker-compose.yaml --profile emulator \
    run --rm -T --no-deps router-emulator sign demo-router-1 ReportResult "${CMD}" SUCCESS "reboot ok" < /dev/null \
  | sed -n "s/^-H '\(.*\)'\$/\1/p")
rmgrpc iotplatform.router.v1.RouterAgentService/ReportResult "${SIGN[@]}" \
  -d "{\"command_id\":\"${CMD}\",\"outcome\":\"COMMAND_OUTCOME_SUCCESS\",\"message\":\"reboot ok\"}"

# Администратор видит итог: SUCCESS, finished_at заполнен
rmgrpc iotplatform.router.v1.RouterAdminService/GetCommand "${AUTH[@]}" -d "{\"command_id\":\"${CMD}\"}"

# Без токена: Code: Unauthenticated
rmgrpc iotplatform.router.v1.RouterAdminService/GetCommand -d "{\"command_id\":\"${CMD}\"}"
```

Повторный `CreateCommand` с тем же `request_id` вернёт ту же команду с её текущим статусом и `created = false`; вторая не создаётся.
Ответ роутера на команду в статусе NEW даёт `FAILED_PRECONDITION`, на чужую или несуществующую команду — `NOT_FOUND`.

### 24.4 Эмулятор роутеров

Эмулятор (`cmd/router-emulator`, пакет `emulator`) — флот `EMULATOR_ROUTERS` роутеров с id `<EMULATOR_ROUTER_PREFIX><N>`,
N от 1. Команды он получает по опросу (`EMULATOR_MODE=poll`) или потоком `WatchCommands` (`watch`), часть — отклоняет (`FAILED`),
часть молчит (зависают в SENT). Доли считаются по
командам: их сумма не больше 1 (проверка при старте). Значения стенда — из `.env.example`:

| Переменная | Значение на стенде | Назначение |
|---|---|---|
| `EMULATOR_MODE` | `poll` | способ получения команд: `poll` — опрос, `watch` — поток `WatchCommands` (раздел 24.11); значения по умолчанию в коде нет |
| `EMULATOR_ROUTERS` | `20` | число роутеров флота |
| `EMULATOR_POLL_INTERVAL` | `10s` | период опроса; при `more_pending` опрос сразу |
| `EMULATOR_EXEC_DELAY` | `2s` | время «выполнения» команды до ответа |
| `EMULATOR_CALL_TIMEOUT` | `5s` | срок одного вызова `PollCommand` или `ReportResult`; сервер молчит — вызов прерывается, роутер опрашивает снова |
| `EMULATOR_WATCH_STREAM_TIMEOUT` | `11m` | срок одного потока `WatchCommands` (режим `watch`), больше `ROUTER_WATCH_MAX_DURATION`; сервер молчит и поток не закрывает — поток прерывается, роутер опрашивает и снова пробует поток |
| `EMULATOR_FAILURE_RATE` | `0.1` | доля команд, на которые роутер отвечает отказом (`ROUTER_FAILED`) |
| `EMULATOR_SILENT_RATE` | `0.05` | доля команд, которые роутер получает и не подтверждает |
| `EMULATOR_ROUTER_PREFIX` | `emu-router-` | префикс id роутеров флота |
| `EMULATOR_TARGET` | `dns:///router-manager:9090` | адрес router-manager: DNS-имя по всем экземплярам, `round_robin` |
| `EMULATOR_METRICS_PORT` | `8082` | порт метрик эмулятора внутри сети Compose (на хост не публикуется) |

Изменить: поправить значение в `.env`, затем `make rm-emulator-up` — контейнер пересоздаётся с новым окружением. Подпись
эмулятора использует `ROUTER_AUTH_KEYS` и `ROUTER_AUTH_CURRENT_KEY_ID`; `router-emulator sign` работает в том же образе
(его собирает `make rm-emulator-up`).

### 24.5 Переменные router-manager

Значения — в `.env.example`; секреты здесь не приводятся. Секреты: `ROUTER_MANAGER_DB_PASSWORD`, `REDIS_PASSWORD`,
`ROUTER_AUTH_KEYS`, `ROUTER_MANAGER_CONSUMER_SECRET`, `ROUTER_MANAGER_READER_SECRET`.

| Переменная | Назначение |
|---|---|
| `ROUTER_MANAGER_IMAGE_TAG` | тег образов router-manager и router-emulator (не `latest`) |
| `ROUTER_MANAGER_PORTS` | диапазон портов хоста для gRPC (по одному на экземпляр) |
| `ROUTER_MANAGER_GRPC_PORT`, `ROUTER_MANAGER_METRICS_PORT` | порты внутри контейнера: gRPC и служебный HTTP (`/metrics`, `/health/*`) |
| `ROUTER_MANAGER_DB_NAME`, `ROUTER_MANAGER_DB_USER`, `ROUTER_MANAGER_DB_PASSWORD` | база и роль; создаёт и обновляет `router-manager-db-init` |
| `ROUTER_MANAGER_DB_URL` | адрес базы без учётки (JDBC-форма не нужна: pgx) |
| `ROUTER_DB_MAX_CONNS`, `ROUTER_DB_CONNECT_TIMEOUT` | пул pgx и ожидание соединения |
| `REDIS_SENTINEL_NODES`, `REDIS_SENTINEL_MASTER`, `REDIS_PASSWORD` | Redis платформы через Sentinel (переменные общие с Java-сервисами) |
| `ROUTER_REDIS_TIMEOUT` | dial, read и write клиента Redis |
| `ROUTER_NEG_CACHE_ENABLED`, `ROUTER_NEG_CACHE_TTL`, `ROUTER_GEN_TTL` | негативный кэш «команды нет» и поколение роутера (ADR-0022) |
| `ROUTER_REQUEST_TIMEOUT` | верхний срок обработки вызова; `ROUTER_NEG_CACHE_TTL + ROUTER_REQUEST_TIMEOUT` должны быть меньше 20 с (проверка при старте) |
| `ROUTER_COMMAND_SENT_TIMEOUT` | срок ожидания ответа роутера после выдачи; по истечении — FAILED (`TIMEOUT`) |
| `ROUTER_STUCK_SCAN_INTERVAL`, `ROUTER_STUCK_SCAN_BATCH` | проход зависших команд: период и размер пачки |
| `ROUTER_EVENT_PUBLISH_INTERVAL`, `ROUTER_EVENT_PUBLISH_BATCH` | публикация событий outbox в журнал (ADR-0025) |
| `ROUTER_STATUS_SNAPSHOT_INTERVAL` | период снимка статусов команд для метрики |
| `ROUTER_PPROF_ENABLED` | `true` включает `/debug/pprof/` на служебном порту; на обычном стенде `false` (нужен нагрузочной проверке, раздел 24.12); без значения сервис не стартует |
| `ROUTER_WATCH_FALLBACK_INTERVAL`, `ROUTER_WATCH_MAX_DURATION`, `ROUTER_WATCH_MAX_STREAMS`, `ROUTER_WATCH_SEND_TIMEOUT`, `ROUTER_GRPC_KEEPALIVE_TIME`, `ROUTER_GRPC_KEEPALIVE_TIMEOUT` | поток `WatchCommands` (раздел 24.11): резервная проверка базы без сигнала, предельное время жизни потока, предел потоков на экземпляр; резерв строго меньше срока жизни потока, иначе сервис не стартует |
| `ROUTER_AUTH_KEYS` | мастер-ключи подписи роутеров: `id:base64[,id:base64]` (секрет) |
| `ROUTER_AUTH_CURRENT_KEY_ID` | идентификатор мастер-ключа, которым подписывает эмулятор |
| `ROUTER_AUTH_MAX_SKEW` | окно времени подписи (±) |
| `ROUTER_AUTH_REPLAY_TTL` | срок записи принятой подписи в Redis и в `router_auth_replay`; не меньше `2 × ROUTER_AUTH_MAX_SKEW` |
| `ROUTER_AUTH_MODE_POLL` | период чтения общей отметки режима PostgreSQL (`router_auth_replay_mode`); `1,5 ×` значение должно быть меньше половины `ROUTER_REQUEST_TIMEOUT`, иначе сервис не стартует |
| `KEYCLOAK_ISSUER_URI`, `KEYCLOAK_JWK_SET_URI`, `KEYCLOAK_JWK_READ_TIMEOUT`, `JWT_CLOCK_SKEW` | проверка сервисных токенов, как у device-service |
| `KEYCLOAK_JWK_REFRESH_INTERVAL` | период обновления ключей подписи токенов (`1h`); без значения сервис не стартует |
| `ROUTER_MANAGER_AUDIENCE` | аудитория токена администратора (`router-manager`) |
| `ROUTER_MANAGER_CONSUMER_SECRET`, `ROUTER_MANAGER_READER_SECRET` | секреты клиентов realm `router-manager-consumer` и `router-manager-reader` (секреты) |
| `ROUTER_GRPC_REFLECTION` | отражение gRPC для grpcurl (на стенде `true`) |
| `ROUTER_MAX_CONCURRENT_STREAMS` | лимит потоков на соединение |
| `ROUTER_SHUTDOWN_TIMEOUT` | срок `GracefulStop` при остановке по SIGTERM |
| `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_SERVICE_NAME`, `LOG_LEVEL` | трассы OTLP в Alloy, имя сервиса в трассах, уровень журнала (строка `command_stuck` пишется вне `LOG_LEVEL`) |
| `PROTOS_VERSION`, `PROTOS_IMAGE_TAG` | версия контракта protos для сборки и образ одноразовой публикации |

Для эмулятора — раздел 24.4. `LOG_LEVEL` и остальные переменные платформы — в `.env.example` с комментариями.

### 24.6 Цели make

| Цель | Что делает | Требует |
|---|---|---|
| `make protos-check` | `buf lint` и `buf breaking` против последнего релиза protos; без публикации | `make nexus-up` |
| `make protos-up` | публикация protos в Nexus одноразовой задачей; запускается вручную, `make up` её не вызывает | Nexus; версия необратима |
| `make rm-generate` | генерация `services/router-manager/internal/gen` из `protos-$(PROTOS_VERSION)` в Nexus | Nexus стенда, Docker |
| `make rm-test` | `go test -race ./...` в контейнере `golang` | Docker; код генерируется сам, если `internal/gen` пуст |
| `make rm-coverage` | покрытие строк пакетов домена, конфигурации, проверок и наблюдаемости, порог 70 % | Docker |
| `make rm-it` | интеграционные тесты (тег `integration`, Testcontainers: PostgreSQL 16, Redis 8.6.7, Keycloak 26.0.8) | Docker с `/var/run/docker.sock`; образы стенда |
| `make rm-emulator-up` | сборка и запуск эмулятора (профиль `emulator`) | работающий router-manager (`make up`) |
| `make rm-quick-check` | `scripts/quick-check.sh`: проверка стенда (раздел 24.2) | `make up PROFILES=observability`, `make rm-emulator-up` |
| `make rm-load` | `scripts/load-check.sh`: нагрузочная проверка (раздел 24.12) | **одноразовый** стенд со своим `COMPOSE_PROJECT_NAME`, `make up PROFILES=observability`, `make rm-emulator-up` |

### 24.7 Ключевые решения

* router-manager заменяет плановый Command Service; связи Camunda и Device Gateway с командами убраны.
* Роутер опрашивает унарным `PollCommand`; выдача — одним выражением `SKIP LOCKED`: команда выдаётся один раз при двух экземплярах.
* Негативный кэш использует поколение роутера и срок меньше двух интервалов опроса.
* Роутеры подписывают запросы HMAC с выведенным ключом; администратор использует сервисный JWT. Повтор подписи проверяется через `SET NX` в Redis, при его сбое — через `router_auth_replay` в PostgreSQL; режим резерва хранится в `router_auth_replay_mode`.
* Контракты `protos` публикуются в Nexus; Go-код генерируется при сборке.
* Зависшие команды переходят в `FAILED` вместе с событием в outbox. Ошибка записи откатывает публикацию строки `command_stuck`, по которой Grafana формирует оповещение.
* База `iot_commands` на общем PostgreSQL использует свою роль и миграции через db-migrator (`IF NOT EXISTS`).
* `request_id` делает создание идемпотентным; `created` и `ErrorInfo` (`COMMAND_NOT_CREATED` / `RESULT_UNKNOWN`) различают исходы.
* Поток `WatchCommands` проверяет подпись при открытии, получает сигнал Redis Pub/Sub и выполняет резервную проверку по таймеру.

### 24.8 Тесты

* unit (`make rm-test`, `go test -race ./...`): 588 тестов (244 верхнего уровня, остальные — подтесты), без `DATA RACE`;
* покрытие строк (`make rm-coverage`): 93,7 %, порог 70 %;
* интеграционные (`make rm-it`): 77 тестов (адаптеры PostgreSQL и Redis — 30, сквозные в `it/` — 47; верхнего уровня 28 и 38) — полный путь, отказ роутера, зависшая команда и оповещение, два экземпляра,
  негативный кэш, Redis на паузе, авторизация администратора и роутера, повтор подписи (в том числе общий режим PostgreSQL при обрыве Redis у одного экземпляра), строка `command_stuck` при `LOG_LEVEL=ERROR`, сроки и трассы, потоковая выдача `WatchCommands` (раздел 24.11).

### 24.9 Типовые проблемы

| Симптом | Что проверить |
|---|---|
| `Unauthenticated` у роутера | подпись: `ROUTER_AUTH_KEYS` и `ROUTER_AUTH_CURRENT_KEY_ID`; время вне окна `ROUTER_AUTH_MAX_SKEW` (в журнале `timestamp outside window`); повтор того же запроса — подписать заново |
| Повтор подписи принят после сбоя Redis | не должно быть: отметка режима общая. Проверить `SELECT pg_until, now() FROM router_auth_replay_mode` и `ROUTER_AUTH_MODE_POLL`; при недоступной отметке экземпляр через три интервала сам включает проверку в PostgreSQL |
| `Unauthenticated` у администратора | токен от `router-manager-consumer`, аудитория `router-manager`; токен брать через `localhost:<порт Keycloak>`, как `iss` в `KEYCLOAK_ISSUER_URI` |
| `PermissionDenied` | нет роли: `commands.write` нужна для `CreateCommand`, `commands.read` — для `GetCommand` |
| `UNAVAILABLE` с `ErrorInfo` `RESULT_UNKNOWN` при `CreateCommand` | повторить тот же вызов с тем же `request_id`: вернётся созданная команда, `created = false` |
| Команда FAILED `TIMEOUT` без ответа роутера | так и задумано: повторной выдачи нет; новую команду создаёт администратор |
| Поток `WatchCommands` отвечает `RESOURCE_EXHAUSTED` | на экземпляре открыто `ROUTER_WATCH_MAX_STREAMS` потоков (метрика `router_manager_watch_streams`); роутер должен вернуться к опросу |
| Команда приходит в поток с задержкой до `ROUTER_WATCH_FALLBACK_INTERVAL` | сигнал не дошёл (Redis недоступен или подписка разорвана): растёт `router_manager_cache_errors_total{op="wake"}`, выдачи идут с `trigger="fallback"` в `router_manager_watch_deliveries_total` |
| `router-manager` или эмулятор не стартует: переменная не задана | в `.env` нет ключей из `.env.example`: `ROUTER_PPROF_ENABLED`, `ROUTER_WATCH_FALLBACK_INTERVAL`, `ROUTER_WATCH_MAX_DURATION`, `ROUTER_WATCH_MAX_STREAMS`, `ROUTER_WATCH_SEND_TIMEOUT`, `ROUTER_GRPC_KEEPALIVE_TIME`, `ROUTER_GRPC_KEEPALIVE_TIMEOUT`, для эмулятора — `EMULATOR_MODE`, `EMULATOR_WATCH_STREAM_TIMEOUT` |
| Нет экземпляра оповещения | поднят ли профиль `observability` (`make logs S=grafana`); правило — Grafana → Alerting → Alert rules |
| `router-manager` не `healthy` | `make logs S=router-manager`; частые причины — база и роль (`router-manager-db-init`), Keycloak, Sentinel |
| `make rm-test` / `make rm-it` не стартуют | Docker Desktop запущен; `rm-it` монтирует `/var/run/docker.sock` |
| Тесты и сборка на чистой копии падают, в рабочей — нет | `git status --ignored`: исходники не должны быть в игноре (`.gitignore` привязывает `out/` к корню); проверка — `git clone` → `make rm-generate` → `make rm-test` |
| `db-migrator-router-manager`: `role "…" does not exist` или `validate failed` | роль в `GRANT` берётся из `ROUTER_MANAGER_DB_USER`; V1 правили после применения — на стенде нужен пересчёт контрольной суммы Flyway (`repair`) по решению владельца стенда |

### 24.10 Снимки стенда

Сняты на поднятом стенде (`make up PROFILES=observability`, `make rm-emulator-up`, нагрузка — эмулятор и `make rm-quick-check`):

* панель Grafana «IoT Platform — router-manager» при работающем эмуляторе — `docs/screenshots/grafana-router-manager.png`;
* трасса опроса в Tempo (`PollCommand` → негативный кэш и одноразовость подписи в Redis → `INSERT router_auth_replay` → `UPDATE`
  выдачи команды) — `docs/screenshots/tempo-trace-router-poll.png`;
* сработавшее оповещение `RouterManagerCommandStuck` с экземплярами по `command_id` —
  `docs/screenshots/grafana-alert-router-manager-command-stuck.png`.

### 24.11 Потоковая выдача WatchCommands

Серверный поток `WatchCommands` стоит рядом с `PollCommand` ([схема](diagrams/rm-watch-commands-sequence.mmd)).
Опрос остаётся: поток — вариант для роутеров, которым нужна малая задержка
выдачи, ценой открытого соединения на роутер. Метод входит в контракт protos 1.1.0 (совместимое добавление, `buf breaking` WIRE_JSON;
публикация версии в Nexus — человеком).

* Подпись — HMAC роутера в метаданных **открытия** потока (метод `WatchCommands`, тело пустое): та же проверка и одноразовость,
  что у унарных вызовов, срок проверки — `ROUTER_REQUEST_TIMEOUT`. Сообщения потока не подписываются.
* Выдача — тот же `UPDATE … SKIP LOCKED`, что у опроса: команда уходит одному потоку ровно один раз, в том числе при двух
  потоках одного роутера на двух экземплярах. Негативный кэш поток не использует.
* Пробуждение — Redis Pub/Sub: после фиксации `CreateCommand` экземпляр публикует `router_id` в канал `router:cmd:wake:v1`;
  у каждого экземпляра одна подписка, получив сигнал, он будит потоки этого роутера. Резерв: поток проверяет базу и без сигнала
  раз в `ROUTER_WATCH_FALLBACK_INTERVAL` — Pub/Sub не доставляет сообщение при разрыве подписки и без подписчиков. Redis
  недоступен — команды не теряются, задержка выдачи не больше резервного интервала. Ошибка публикации ответ `CreateCommand` не меняет.
* Поток живёт не дольше `ROUTER_WATCH_MAX_DURATION` и закрывается статусом `OK` (так же при остановке экземпляра); роутер
  подключается заново **с новой подписью**. Сверх `ROUTER_WATCH_MAX_STREAMS` — `RESOURCE_EXHAUSTED`, роутер возвращается к опросу.
* Роутер, умерший без закрытия соединения (питание, сеть), и клиент, который не читает поток, не держат его до срока жизни:
  первого обнаруживает проверка живости сервера (`ROUTER_GRPC_KEEPALIVE_*`), второго — срок отправки `ROUTER_WATCH_SEND_TIMEOUT`.
  До обнаружения (не дольше `ROUTER_GRPC_KEEPALIVE_TIME` + `ROUTER_GRPC_KEEPALIVE_TIMEOUT`, 40 с на стенде) выдача может отдать
  команду мёртвому потоку: она останется `SENT` и станет `FAILED (TIMEOUT)`, как при обрыве.
* Команда, выданная потоку и не доставленная из-за обрыва, остаётся `SENT`: нет ответа за `ROUTER_COMMAND_SENT_TIMEOUT` — FAILED
  (`TIMEOUT`) и оповещение, как у опроса. Отдельного подтверждения доставки нет, итог — `ReportResult`.

| Переменная | На стенде | Назначение |
|---|---|---|
| `ROUTER_WATCH_FALLBACK_INTERVAL` | `5s` | резервная проверка базы без сигнала (строго меньше срока жизни потока) |
| `ROUTER_WATCH_MAX_DURATION` | `10m` | предельное время жизни потока |
| `ROUTER_WATCH_MAX_STREAMS` | `10000` | предел открытых потоков на экземпляр |
| `ROUTER_WATCH_SEND_TIMEOUT` | `5s` | срок отправки одной команды в поток (меньше срока жизни потока): клиент жив, но не читает — поток закрывается статусом `DEADLINE_EXCEEDED`, место освобождается |
| `ROUTER_GRPC_KEEPALIVE_TIME`, `ROUTER_GRPC_KEEPALIVE_TIMEOUT` | `30s`, `10s` | проверка живости клиента сервером: PING раз в `TIME`, нет ответа за `TIMEOUT` — соединение закрыто, поток и место под него освобождены (в сумме меньше срока жизни потока) |
| `EMULATOR_MODE` | `poll` | `watch` — флот эмулятора получает команды потоком |
| `EMULATOR_WATCH_STREAM_TIMEOUT` | `11m` | срок одного потока у эмулятора, больше `ROUTER_WATCH_MAX_DURATION`; сервер молчит — поток прерывается, роутер опрашивает и снова пробует поток |

**Ограничения потоковой выдачи (не проверялись и не доработаны; необязательная часть):**

* Нет разброса. Срок жизни потока и резервная проверка не размазаны по времени: после перезапуска экземпляра или деплоя роутеры
  возвращаются почти одновременно, дальше резерв и переподключения идут синхронными волнами (каждое подключение — проверка подписи
  в Redis и один `IssueNext`). Под нагрузкой это не измерялось; у опроса разброс есть (`StartJitter` эмулятора).
* Резервная проверка не использует негативный кэш: при `ROUTER_WATCH_MAX_STREAMS` потоках и интервале 5 с это до 2000 запросов/с к
  PostgreSQL на 10 000 потоков (расчёт; измерено на 1000 роутеров — `docs/load/router-manager-load.md`, разделы 5 и 6).
* Метрики потока (`router_manager_watch_streams`, `router_manager_watch_deliveries_total`) на панели Grafana `router-manager` не
  выведены, оповещения на недоступность подписки Pub/Sub нет: рост резерва виден только в метриках напрямую.
* Проверка живости клиента (`ROUTER_GRPC_KEEPALIVE_*`) на стенде проверена один раз: пять потоков настоящего эмулятора, контейнер
  заморожен `docker pause` (соединение не закрыто, PING без ответа) — `router_manager_watch_streams` упала с 5 до 0 на 42-й секунде
  при ожидаемых 40 с (шаг опроса 5–6 с). Срок отправки `ROUTER_WATCH_SEND_TIMEOUT` на стенде не проверялся — только unit-тестами на
  соединении в памяти; обрыв сети настоящим разрывом (а не заморозкой процесса) не воспроизводился. Не проверялись: смена мастера Redis через Sentinel для потока
  (проверена пауза Redis); резервная проверка при интервале не
  меньше `ROUTER_NEG_CACHE_TTL` отдельным прогоном (в отчёте нагрузки это расчёт).

Метрики: `router_manager_watch_streams` (открытые потоки), `router_manager_watch_deliveries_total{trigger}` (`initial` — при
открытии потока, `notify` — по сигналу, `fallback` — по резервной проверке), `router_manager_cache_errors_total{op="wake"}` (сигнал не
опубликован). Метки `router_id` нет. Длительность вызова `WatchCommands` в `grpc_server_handling_seconds` — время жизни потока, а не
время ответа.

Пример (объявления `rmgrpc`, `TOKEN` и `AUTH` — раздел 24.3). В первом терминале откройте поток `demo-router-1`
(`-max-time` ограничивает просмотр):

```bash
SIGN=()
while IFS= read -r line; do SIGN+=(-H "$line"); done < <(
  docker compose --env-file .env -f infrastructure/docker-compose.yaml --profile emulator \
    run --rm -T --no-deps router-emulator sign demo-router-1 WatchCommands < /dev/null \
  | sed -n "s/^-H '\(.*\)'\$/\1/p")
rmgrpc iotplatform.router.v1.RouterAgentService/WatchCommands "${SIGN[@]}" -max-time 60 -d '{}'
```

Во втором терминале создайте команду — она сразу появится в потоке первого, в базе станет `SENT`; ответ роутера — `ReportResult`, как в 24.3:

```bash
rmgrpc iotplatform.router.v1.RouterAdminService/CreateCommand "${AUTH[@]}" \
  -d '{"router_id":"demo-router-1","type":"COMMAND_TYPE_REBOOT","request_id":"demo-watch-1"}'
```

Тесты: `make rm-test`, `make rm-it` — сквозные `it/watch_test.go` (сигнал со второго экземпляра, два потока на двух экземплярах —
каждая команда один раз, Redis на паузе — выдача по резерву, оборванный поток — FAILED `TIMEOUT`, срок жизни и предел потоков,
остановка экземпляра, флот эмулятора в режиме `watch`). Не проверено: смена мастера Redis через Sentinel (проверена пауза Redis) и
работа потока под нагрузкой на стенде (24.12).

### 24.12 Нагрузочная проверка (FR-027)

Одноразовый проверочный стенд: отдельный `COMPOSE_PROJECT_NAME`, стенд владельца не трогать. Скрипт очищает очередь команд (`TRUNCATE router_commands CASCADE`) и без `RM_LOAD_CONFIRM_DISPOSABLE=yes` отказывается работать, не тронув стенд. Скрипт пересоздаёт `router-manager`
и при `RM_LOAD_RESTART_POSTGRES=yes` перезапускает `postgres` с `pg_stat_statements` (`infrastructure/docker-compose.load.yaml`).

```bash
make up PROFILES=observability && make rm-emulator-up
RM_LOAD_CONFIRM_DISPOSABLE=yes RM_LOAD_RESTART_POSTGRES=yes make rm-load
```

Параметры — переменные `RM_LOAD_*` (`scripts/load-check.sh`, начало файла): число роутеров, интервал опроса, длительность, длительность
профиля, каталог результатов, число создателей команд `RM_LOAD_CREATE_WORKERS`, `RM_LOAD_COMPARE_WATCH=no` отключает сравнение с потоком.

Что делает скрипт: (1) прогон с негативным кэшем и (2) без него: частота опросов, p50/p95/p99 ответа, доля ответов из кэша, нагрузка на
`router_commands` по `pg_stat_statements`, профиль CPU `/debug/pprof/profile` (`ROUTER_PPROF_ENABLED=true` на время прогона) и `pprof -top`;
(3) два прогона «опрос против потока» (`EMULATOR_MODE=poll` и `watch`): команды создаются во время прогона сервисным токеном,
в сводке — задержка выдачи по `created_at` команды, нагрузка на базу, выдачи потоку по причинам. Эмулятор отдельно:
`router-emulator load` (`EMULATOR_LOAD_DURATION`, `EMULATOR_LOAD_SCRAPE_URLS`).

Бенчмарк подписи (пул объектов на горячем пути): `go test -run XXX -bench . -benchmem -count=5 -cpu 1 ./internal/routerauth/` в
`services/router-manager` (в контейнере `golang`). Методика, измеренные выделения и результаты стенда —
[docs/load/router-manager-load.md](docs/load/router-manager-load.md); числа вносятся только из реального прогона.

Результаты прогона на одноразовом стенде (1000 роутеров, опрос раз в 1 с, 60 с, остальные сервисы стенда остановлены; условия и
ограничения — в документе): негативный кэш сократил запросы к `router_commands` с 58 826 до 4115 (в 14,3 раза); в профиле CPU
главное — проверка одноразовости подписи (`ReplayGuard.Check` 25,9 %), а не сама подпись (`Keyring.Verify` 2,0 %); задержка
выдачи p50 — 558,5 мс при опросе и 8,3 мс при потоке, но поток с резервной проверкой раз в 5 с дал в 2,9 раза больше запросов к
базе (12 598 против 4362). При 2000 роутерах результат зависит от загрузки хоста (раздел 3 документа), поэтому на одном хосте
число роутеров лучше брать с запасом по процессору (`RM_LOAD_ROUTERS=1000`) и остановить сервисы, не участвующие в опросе.

## 25. API Orchestrator: запуск, smoke и ручная сверка MANUAL_REVIEW

### Порядок публикации на чистом Nexus

`make up` не публикует библиотеки и контракты: на чистом Nexus (после `make clean` или на новом стенде) сервисы не
соберутся, пока версии не опубликованы. Опубликуйте артефакты по порядку и только потом поднимайте стенд:

```bash
make nexus-up LOCAL_PORTS=yes   # порт Nexus на 127.0.0.1 на время публикации с хоста
make avros-up LOCAL_PORTS=yes   # avros в Nexus (или make avros-release LOCAL_PORTS=yes с хоста: проверки, публикация и тег)
make protos-up LOCAL_PORTS=yes
make ds-client-release LOCAL_PORTS=yes # device-service-client; скрипт ходит в localhost:${NEXUS_PORT}
source avros/scripts/nexus-env.sh
require_nexus
with_publisher ./gradlew --console=plain --no-daemon :services:event-service-client:build :services:event-service-client:publish -PnexusUrl="${NEXUS_URL}"
```

Без `LOCAL_PORTS=yes` базовый Compose не объявляет хостовый порт Nexus (и Schema Registry); с `LOCAL_PORTS=yes`
подключается `infrastructure/docker-compose.local.yaml` и порт публикуется только на `127.0.0.1`. Это нужно хостовым
командам публикации (`make avros-release`, `make avros-check`, `make avros-bootstrap`, `make ds-client-release` и
ручному `with_publisher` ниже): они обращаются к `http://localhost:${NEXUS_PORT}` (avros-цели — ещё и к Schema
Registry), и без опубликованного порта проверки Nexus/Schema Registry получат HTTP 000. Поэтому в блоке выше
`LOCAL_PORTS=yes` передан всем командам make на время публикации: иначе Compose при следующей команде без override
пересоздаст Nexus и Schema Registry без портов. Обычный `make up` и `make nexus-up` без `LOCAL_PORTS=yes` порты на
хост не публикуют; контейнерным `make avros-up` и `make protos-up` достаточно сети Compose. На Linux для сборки
без хостового порта используй `make up`: Makefile передаст сборщику адрес контейнера Nexus. На macOS сборка
обращается к `host.docker.internal:${NEXUS_PORT}` — для пересборки оставь `LOCAL_PORTS=yes`.

Отдельной цели make для `event-service-client` нет: он публикуется вручную командой выше (аналог `make ds-client-release`,
учётная запись публикатора и адрес Nexus берутся из корневого `.env` через `avros/scripts/nexus-env.sh`). Повторная
публикация уже выпущенной версии отклоняется — `maven-releases` не перезаписывается, поднимите `version` в
`build.gradle.kts` модуля. После публикации `make up` сам запускает регистрацию схем (`schema-register`) и сервисы.

При обновлении существующего стенда **до запуска** сверьте его env-файл с `.env.example`: добавьте новые переменные,
сохранив действующие секреты, и обновите изменившиеся значения. В частности, `KEYCLOAK_ISSUER_URI` для Compose теперь
`http://keycloak:8080/realms/iot-platform` (при другом realm укажите его имя), а `PROTOS_VERSION` — `1.2.0`.
Прежний issuer с `localhost:8080` не совпадает с `iss` новых токенов: сервисы могут быть healthy, но возвращать 401.
Также задайте три лимита `EVENTS_CLICKHOUSE_MAX_*`, перечисленные ниже; один TLS-каталог на стенд подготовьте по
инструкции далее. Не заменяйте env-файл целиком: в нём находятся действующие секреты и настройки томов стенда.

API Orchestrator и `event-service` входят в базовый Compose-стенд. Публичный API — HTTPS на хостовом порту
`API_ORCHESTRATOR_PORT` (в `.env.example` — `8086`, origin — `https://localhost:8086`). **До `make up`** положите в
`API_ORCHESTRATOR_TLS_DIR` (по примеру — `/etc/iot-platform/tls`) PEM-файлы `server.crt` и `server.key`. Сертификат должен
содержать SAN для имени из origin. Каталог монтируется только для чтения в `/run/tls`; пользователь `app` из образа
должен читать оба файла. На Linux согласуйте владельца/группу каталога и ключа с UID/GID пользователя `app` в образе
(`id app` в контейнере); оставьте ключ `640`, каталог `750`. Не добавляйте ключи в Git. HTTPS внутри контейнера — `8080`,
management HTTP — `8081`, без публикации management-порта.

Используйте выданную пару или создайте отдельную локальную пару для `localhost` (Bash и OpenSSL 3). Рецепт не
перезаписывает прежнюю пару и держит ключ CA вне каталога, который будет смонтирован в контейнер:

```bash
set -eu
umask 077
mkdir -p "$HOME/.local/share/iot-platform"
PKI_DIR=$(mktemp -d "$HOME/.local/share/iot-platform/pki.XXXXXX")
TLS_DIR="$PKI_DIR/server"
mkdir -m 750 "$TLS_DIR"
openssl req -x509 -newkey rsa:3072 -nodes -days 30 \
  -keyout "$PKI_DIR/local-ca.key" -out "$PKI_DIR/local-ca.crt" \
  -subj '/CN=IoT Platform local development CA' \
  -addext 'basicConstraints=critical,CA:TRUE' \
  -addext 'keyUsage=critical,keyCertSign,cRLSign'
openssl req -new -newkey rsa:3072 -nodes \
  -keyout "$TLS_DIR/server.key" -out "$PKI_DIR/server.csr" \
  -subj '/CN=localhost'
printf '%s\n' 'subjectAltName=DNS:localhost' 'basicConstraints=critical,CA:FALSE' \
  'keyUsage=critical,digitalSignature,keyEncipherment' 'extendedKeyUsage=serverAuth' \
  > "$PKI_DIR/server.ext"
openssl x509 -req -in "$PKI_DIR/server.csr" -CA "$PKI_DIR/local-ca.crt" \
  -CAkey "$PKI_DIR/local-ca.key" -CAcreateserial -days 30 -sha256 \
  -extfile "$PKI_DIR/server.ext" -out "$TLS_DIR/server.crt"
chmod 640 "$TLS_DIR/server.key"
chmod 644 "$TLS_DIR/server.crt"
openssl verify -CAfile "$PKI_DIR/local-ca.crt" -verify_hostname localhost "$TLS_DIR/server.crt"
printf 'API_ORCHESTRATOR_TLS_DIR=%s\nORCH_SMOKE_CA_FILE=%s\n' "$TLS_DIR" "$PKI_DIR/local-ca.crt"
```

Перенесите выведенный `API_ORCHESTRATOR_TLS_DIR` в env-файл стенда. Для smoke с частным CA отдельно экспортируйте
`ORCH_SMOKE_CA_FILE`; для системно доверенного CA переменная не нужна. На одноразовом стенде с отдельным env-файлом
используйте один и тот же `ENV_FILE` и явный `COMPOSE_PROJECT_NAME` при запуске и проверке. После подготовки TLS:

```bash
make up                         # базовый стенд, включая event-service и api-orchestrator
make up PROFILES=observability  # дополнительно Alloy/Grafana/Mimir/Loki/Tempo
make health
make urls
```

Запросы `event-service` к ClickHouse ограничены по времени и объёму чтения: `EVENTS_CLICKHOUSE_MAX_EXECUTION_TIME_SECONDS`,
`EVENTS_CLICKHOUSE_MAX_ROWS_TO_READ`, `EVENTS_CLICKHOUSE_MAX_BYTES_TO_READ`. При исчерпании бюджета API отдаёт 503 вместо
неполной выборки.

Чтобы увидеть именно список сервисов Compose без их публикации и запуска контейнеров:

```bash
docker compose --env-file .env -f infrastructure/docker-compose.yaml config --services
```

Для прямого Compose используйте корневой env-файл явно, чтобы не получить пустые подстановки:

```bash
docker compose --env-file .env -f infrastructure/docker-compose.yaml ps api-orchestrator event-service
# Фактический порт опубликованного HTTPS API:
docker compose --env-file .env -f infrastructure/docker-compose.yaml port api-orchestrator 8080
```

`API_ORCHESTRATOR_SAGA_REVIEW_INTERVAL=30s` задаёт период сверки числа открытых инцидентов с Axon, а не срок операции. Срок задаёт `API_ORCHESTRATOR_SAGA_DEADLINE`. Для сквозной проверки на отдельном стенде используйте `ORCHESTRATION_TRACE_PROBABILITY=1.0`.

### Smoke

`make orchestration-quick-check` проверяет уже поднятый отдельный Compose-проект `iot-smoke-*`. Make берёт origin, порт и
тестовые учётные данные Keycloak из разрешённой конфигурации Compose (`ENV_FILE`, по умолчанию `.env`), не выводя их в лог.
Имя проекта, устройство, версии и параметры управляемого отказа задаются явно, не берутся из env-файла:

```bash
COMPOSE_PROJECT_NAME=iot-smoke-local \
ORCH_SMOKE_DEVICE_ID='<device-id>' \
ORCH_SMOKE_TARGET_VERSION='2.0.0' \
ORCH_SMOKE_OTHER_VERSION='1.9.0' \
make orchestration-quick-check ENV_FILE="$HOME/.config/iot-platform/smoke.env"
```

При прямом запуске `infrastructure/scripts/orchestration-quick-check.sh` дополнительно экспортируйте
`API_ORCHESTRATOR_ORIGIN`, `API_ORCHESTRATOR_PORT` и обе пары `KEYCLOAK_TEST_*_USERNAME`/`*_PASSWORD`. Smoke проверяет
HTTPS-сессию, права и CSRF, чтение, идемпотентность старта, смену payload с тем же ключом и статус `SUCCEEDED`.
Управляемый отказ требует `ORCH_SMOKE_FAILURE` (`event-read` или `event-rejected`) и `ORCH_SMOKE_FAILURE_CONFIRM`,
совпадающего с `COMPOSE_PROJECT_NAME`. `event-read` проверяет частичный ответ и в `finally` снимает `docker pause` с
проверенного контейнера. `event-rejected` ожидает `ROLLED_BACK` после `CANCELLED` и `RESTORE`. Это не заменяет ручную
сверку `MANUAL_REVIEW` и восстановление после перезапуска. Не выполняйте smoke на общем или рабочем проекте.

Для проверки компенсации подготовьте устройство с привязанным роутером без активного агента. При частном центре сертификации укажите `ORCH_SMOKE_CA_FILE`. Экспортируйте переменные smoke и имя одноразового проекта. Следующий сценарий временно меняет адрес Schema Registry только у `event-service`. Ошибка сериализации до отправки в Kafka позволяет отменить ещё не выданную команду.

```bash
(
  set -eu
  case "${COMPOSE_PROJECT_NAME:-}" in iot-smoke-*) ;; *) exit 1 ;; esac
  ENV_FILE=${ENV_FILE:-.env}
  compose() { docker compose --env-file "$ENV_FILE" -p "$COMPOSE_PROJECT_NAME" -f infrastructure/docker-compose.yaml "$@" up -d --no-build --no-deps --wait event-service; }
  trap 'compose' EXIT
  compose -f infrastructure/docker-compose.event-rejected.yaml
  ORCH_SMOKE_FAILURE=event-rejected ORCH_SMOKE_FAILURE_CONFIRM="$COMPOSE_PROJECT_NAME" make orchestration-quick-check ENV_FILE="$ENV_FILE"
)
```

Ожидается `ROLLED_BACK` после выхода пользователя. Сверьте `CANCELLED` у router-manager, `APPLIED` у RESTORE и прежнюю версию в реестре. В Tempo найдите исходный POST и `CancelCommand` по одному `traceId`. После возврата штатной конфигурации проверьте здоровье `event-service`. В обычном сценарии `SUCCEEDED` означает принятие обновления, а не установку на устройстве.

### Операторская сверка MANUAL_REVIEW

`MANUAL_REVIEW` означает неопределённый или небезопасный автоматический исход, а не разрешение повторить запрос. Операция продолжает занимать устройство. Активный инцидент виден в Grafana: правило `OrchestrationManualReview` в папке `IoT Platform` переходит в `Alerting`, а панель «MANUAL_REVIEW сейчас» показывает gauge `orchestration_manual_review`; внешняя доставка уведомлений в этой конфигурации не настроена, сигнал — состояние Grafana. Сначала найдите `operationId` по `Location`/статусу, затем сверьте неизменяемую историю Axon и реальные эффекты у владельцев:

1. По истории операции подтвердите `deviceId`, текущий шаг, `stepId`, `AttemptStarted`, `commandId`/`request_id`, `eventId` и причину ручной проверки. Не считайте отсутствие ответа доказательством отсутствия эффекта.
2. Сверьте SET и запись/журнал версии на primary по `deviceId` и `stepId`; для команды проверьте `routerId` + `request_id` и фактический статус у router-manager; для EVENT найдите `eventId=operationId` и сопоставьте устройство, тип, источник, время и payload. Учитывайте, что GET на чтение модели может отставать.
3. Если операция не завершилась, примените необходимые штатные действия владельцев сервиса по подтверждённому состоянию. Не повторяйте POST, CREATE, CANCEL или RESTORE «на всякий случай». При конфликте версии/владельца не перезаписывайте новое состояние.
4. Только после сверки и устранения неоднозначности зафиксируйте решение операторской командой в контейнере `api-orchestrator`:

```bash
docker compose --env-file .env -f infrastructure/docker-compose.yaml exec -T api-orchestrator \
  java -cp 'BOOT-INF/classes:BOOT-INF/lib/*' \
  com.github.gluhov.iotplatform.orchestrator.config.ResolveAgentReview \
  --reconciled operationId deviceId operatorId incidentId
```

Подставьте UUID операции, точный `deviceId`, идентификатор оператора и номер инцидента. При успехе команда печатает `RESOLVED_MANUALLY`; проверьте статус операции и снижение `orchestration_manual_review` после сверки. При конфликте заново прочитайте историю. Не освобождайте устройство прямой правкой БД.

### Снимки стенда

* RED/USE, переходы и компенсации саги, состояние breaker-ов и gauge `MANUAL_REVIEW` — `docs/screenshots/grafana-api-orchestrator.png`;
* RED HTTP и USE пулов ClickHouse, Kafka producer и executor — `docs/screenshots/grafana-event-service.png`;
* одна трасса компенсации `event-rejected` через все пять сервисов с `CreateCommand` и `CancelCommand` — `docs/screenshots/tempo-trace-agent-update.png`;
* обезличенная запись сессии в Redis (ключ, TTL и зашифрованное AES-GCM значение без открытых токенов) — `docs/screenshots/redis-session-redacted.png`.
