# Данные и состояния

| Владелец | Данные | Инвариант |
|---|---|---|
| Redis, оркестратор | `orchestrator:session:v1:<sha256(sessionId)>:<fingerprint>`; `sub`, `sid` от Keycloak, зашифрованные access/refresh, поколение, CSRF verifier, абсолютный срок | TTL не превышает оставшийся refresh/SSO срок и срок локальной сессии. Refresh CAS только по существующей записи и тому же поколению; нет перезаписи после удаления. Аренда для refresh не влияет на право доступа |
| Axon Server | Операция `operationId` UUID, `issuer/sub`, хеш `Idempotency-Key`, хеш канонического `(deviceId,targetVersion)`, `deviceId`, предыдущая и целевая версия, `routerId`, `commandId`, стабильные идентификаторы шагов, время и trace context | Идемпотентность в области `(issuer, sub, key)`; ключ хранится вместе с историей; одинаковый ключ с другим payload — 409. Один незакрытый процесс на устройство, включая `MANUAL_REVIEW` |
| PostgreSQL шардов за Proxy | `devices.desired_agent_version` (nullable), `devices.last_agent_operation_id` (nullable), журнал `device_agent_changes` с уникальным `(device_id, step_id)`, `operation_id`, `old_version`, `new_version`, `router_id`, `result`/`reason` | Фиксация apply/restore и исхода в одной транзакции у `device-collector-service`, проверка существования/удаления и валидной привязки; компенсация проверяет владельца изменения и умеет вернуть `null`. Journal читается по ключу шардирования с primary, не давая device-service полномочий записи |
| PostgreSQL команд | Существующие идентификаторы, новый терминальный `CANCELLED`, `finished_at` | `NEW → CANCELLED` либо `NEW → SENT → SUCCESS/FAILED`, оба перехода атомарно взаимоисключающие. `CancelCommand` для `CANCELLED` повторно подтверждает отмену, `sent_at != null` означает «уже выдавалась» независимо от результата |
| ClickHouse | Существующая `device_events`, поля `device_id`, `event_id`, `timestamp_ms`, `event_type`, `source_system`, `payload`, `ingested_at` | Повтор сохраняет неизменный `(device_id, event_date, timestamp_ms, event_id)` и payload; `FINAL` убирает видимые дубли одного ключа без ожидания merge |

## Данные для восстановления

В одной записи `UpdateAccepted(operationId, K1, D1, targetVersion, H, traceparent)` до 202 сохраняются `K1 = (issuer, sub, hash(Idempotency-Key))`, `D1 = deviceId` и точное значение `targetVersion`. `H` — хеш канонического запроса, для сравнения повторов, не источник версии. Прежняя версия и `routerId` станут известны только после `APPLIED` шага SET, `commandId` — после подтверждения CREATE.

Если есть только принятие, обработчик условно записывает `AttemptStarted` с шагом, ключом и абсолютным сроком. Вызов отправляет только тот, кто успешно записал начало попытки. Если запись уже была при восстановлении, её ключ и срок используются только для сверки. Для EVENT фиксируются также исходные время и содержимое события. См. [матрицу восстановления](recovery.md).

Состояния операции: `ACCEPTED → RUNNING → SUCCEEDED`; `RUNNING → COMPENSATING → ROLLED_BACK`; если не сделано ни одного изменения при доказанном отказе первого шага — `FAILED`; при неизвестном результате к сроку, невозможной или неуспешной компенсации — `MANUAL_REVIEW` и зафиксированное операторское закрытие `RESOLVED_MANUALLY`. `SUCCEEDED` не означает, что роутер уже установил агент. Пользователю отдаётся только статус/категория отказа, не внутренний журнал и не содержимое токенов.

Каждый шаг имеет состояния `READY → ATTEMPT_STARTED → ACCEPTED | REJECTED | UNKNOWN`; для `UNKNOWN` допустима только сверка результатом чтения до дедлайна. Журнал операции — события Axon; таблица `device_agent_changes` не хранит состояние саги, только исход команды владельца записи. Axon TokenStore хранит позиции обработки, не операции.


## Форматы идентификаторов (правило владельца)

| Поле | Шаблон | Владелец | Где проверяется |
|---|---|---|---|
| `deviceId` | `^[^/\s]+$` | device-service | контракты device-service, event-service и оркестратора; path-параметр до 202 и до вызова downstream |
| `targetVersion` | `^[0-9A-Za-z.+-]{1,32}$` | router-manager | контракты оркестратора и device-service; до 202 и до изменения версии |
| `routerId` | `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$` | router-manager | привязка `attributes.routerId` в device-collector; до UPDATE, отказ `ROUTER_ID_INVALID` |

## Порог кэша после изменения версии

`SET` и `RESTORE` в `devices` увеличивают `version` строки; после коммита (для `APPLIED` и повтора, включая повтор после сбоя кэша между коммитом и сбросом) `device-collector-service` поднимает порог кэша чтения `raiseFloor` до версии строки. Результат шага несёт версию строки, в том числе в ветке повтора.

## Представление payload события

В ClickHouse `device_events.payload` — строка Avro (`string`), записанная сборщиком как есть. В API event-service поле `Event.payload` — JSON-объект; если сохранённая строка не JSON-объект или невалидный JSON, отдаётся `payload=null`. Правило одинаково для чтения по ID и страницы.
