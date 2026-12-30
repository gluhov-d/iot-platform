SHELL         := /bin/bash
ROOT_DIR      := $(shell cd $(dir $(lastword $(MAKEFILE_LIST))) && pwd)
INFRA_DIR     := $(ROOT_DIR)/infrastructure
ENV_FILE      := $(ROOT_DIR)/.env
COMPOSE_FILE  := $(INFRA_DIR)/docker-compose.yaml
SERVICE_DIR   := $(ROOT_DIR)/services/events-collector-service
# Многомодульная сборка: wrapper в корне, задачи сервиса - по пути Gradle-проекта
GRADLE        := cd $(ROOT_DIR) && ./gradlew
SERVICE_PROJ  := :services:events-collector-service
# device-collector-service (реестр устройств)
DCS_DIR       := $(ROOT_DIR)/services/device-collector-service
DCS_PROJ      := :services:device-collector-service
# device-service (API устройств)
DS_DIR        := $(ROOT_DIR)/services/device-service
DS_PROJ       := :services:device-service
# device-service-client (клиент API device-service)
DS_CLIENT_DIR  := $(ROOT_DIR)/services/device-service-client
DS_CLIENT_PROJ := :services:device-service-client
# failed-events-processor (архив ошибок в MinIO)
FEP_DIR       := $(ROOT_DIR)/services/failed-events-processor
# event-service (события устройств)
EVENT_SERVICE_DIR  := $(ROOT_DIR)/services/event-service
EVENT_SERVICE_PROJ := :services:event-service
# api-orchestrator (публичный API и оркестрация)
ORCHESTRATOR_DIR  := $(ROOT_DIR)/services/api-orchestrator
ORCHESTRATOR_PROJ := :services:api-orchestrator

# Профили Compose: пусто - базовый стенд;
#	make up PROFILES=observability		- плюс Mimir/Grafana/Loki/Tempo/Alloy
#	make up PROFILES=tools	- плюс Kafka UI
#	make up PROFILES="observability platform" - плюс окружение модуля
PROFILES ?=
COMPOSE_BASE  := docker compose --env-file $(ENV_FILE) -f $(COMPOSE_FILE)
COMPOSE       := $(COMPOSE_BASE) $(if $(filter yes,$(LOCAL_PORTS)),-f $(INFRA_DIR)/docker-compose.local.yaml) $(foreach p, $(PROFILES),--profile $(p))

# Значение переменной в том виде, как его разобрал Compose из .env.
# Только для портов и имён - пароли берутся из окружения контейнера.0
compose_env = $$($(COMPOSE) config --environment | sed -n 's/^$(1)=//p')

# Одноразовые задачи: должны завершиться с кодом 0.
# Все остальные сервисы из compose считаются долгоживущими и обязаны стать healthy.
INIT_SERVICES := kafka-init minio-init nexus-init keycloak-provision schema-register clickhouse-init shard-replication-init db-migrator router-manager-db-init db-migrator-router-manager
# Долгоживущие сервисы без healthcheck (в образе нет shell, curl и wget): достаточно состояния running;
# их готовность проверяют скрипты (mimir - make obs-check)
NO_HEALTHCHECK_SERVICES := mimir
WAIT_TIMEOUT ?= 300

.DEFAULT_GOAL := help
.PHONY: help up up-obs nexus-up registry-up down stop start restart ps logs health urls pull build clean reset kafka-reset \
        psql redis-cli clickhouse-cli minio-check minio-ilm-expiry-check obs-check topics check check-local test integration-test coverage \
        avros-up avros-check avros-release avros-bootstrap protos-check protos-up proxy-sql shard-of replication-status shard-backup shard-restore backup backup-list clickhouse-restore backup-check dcs-test dcs-it dcs-coverage dcs-quick-check ds-test ds-it ds-coverage ds-quick-check ds-client-check ds-client-release fep-quick-check event-test event-it event-coverage orchestrator-test orchestrator-it orchestrator-coverage orchestration-quick-check failed-replay failed-replay-test schemas-register schemas rm-generate rm-test rm-coverage rm-it rm-emulator-up rm-quick-check rm-load

## ----------------------------------------------------------------- Справка
help: ## Показать список команд
	@echo "IoT Platform — доступные команды:"
	@echo ""
	@grep -hE '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'
	@echo ""

## ------------------------------------------------------------ Жизненный цикл
up: ## Поднять всю инфраструктуру (PROFILES=observability - с наблюдаемостью) и дождаться готовности
	@echo "==> Запуск инфраструктуры IoT Platform (профили: $(if $(PROFILES),$(PROFILES),базовый))"
	@$(MAKE) --no-print-directory nexus-up
	@# На Linux сборщик обращается к контейнеру Nexus без публикации порта на хосте.
	@if [ "$$(uname -s)" = Linux ]; then \
	  ip=$$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$$($(COMPOSE) ps -q nexus)") && test -n "$$ip" && \
	  $(COMPOSE) build --build-arg "NEXUS_URL=http://$$ip:8081"; \
	else $(COMPOSE) build; fi
	@$(COMPOSE) up -d --no-build
	@$(MAKE) --no-print-directory wait
	@$(MAKE) --no-print-directory urls

up-obs: ## То же, что make up PROFILES=observability
	@$(MAKE) --no-print-directory up PROFILES=observability

nexus-up: ## Поднять только Nexus и дождаться его настройки (nexus-init)
	@echo "==> Nexus: запуск и настройка (первый старт - 1-2 минуты)"
	@$(COMPOSE) up -d nexus-init
	@$(COMPOSE) wait nexus-init >/dev/null || { \
	  echo "!!! nexus-init завершился с ошибкой:"; $(COMPOSE) logs --no-log-prefix --tail=15 nexus-init; exit 1; }

registry-up: ## Поднять Kafka и Schema Registry (проверка схем перед публикацией avros в Nexus без неё не работает)
	@echo "==> Schema Registry: запуск"
	@$(COMPOSE) up -d --wait schema-registry >/dev/null || { \
	  echo "!!! Schema Registry не поднялась:"; $(COMPOSE) logs --no-log-prefix --tail=15 schema-registry; exit 1; }

down: ## Остановить и удалить контейнеры всех профилей (тома сохраняются)
	@echo "==> Остановка инфраструктуры"
	@$(COMPOSE) --profile '*' down --remove-orphans

stop: ## Приостановить контейнеры без удаления
	@$(COMPOSE) stop

start: ## Запустить ранее остановленные контейнеры
	@$(COMPOSE) start

restart: ## Перезапустить всё окружение
	@$(MAKE) --no-print-directory down
	@$(MAKE) --no-print-directory up

clean: ## Удалить контейнеры всех профилей вместе с томами (данные будут потеряны)
	@echo "==> Удаление контейнеров и томов"
	@$(COMPOSE) --profile '*' down -v --remove-orphans

reset: clean up ## Полный пересоздание окружения с нуля

KAFKA_SERVICES := kafka kafka-init schema-registry kafka-exporter events-collector-service device-collector-service failed-events-processor

kafka-reset: ## Пересоздать только том Kafka (сообщения, офсеты и схемы будут потеряны)
	@echo "!!! Будут удалены ВСЕ данные Kafka: сообщения во всех топиках, офсеты"
	@echo "!!! консьюмер-групп и Avro-схемы Schema Registry (топик _schemas)."
	@echo "    Данные PostgreSQL, ClickHouse, MinIO и остальных сервисов не затрагиваются."
	@[ "$(FORCE)" = "1" ] || { read -p "Продолжить? [y/N] " a; [ "$$a" = "y" ] || { echo "Отменено"; exit 1; };}
	@$(COMPOSE) --profile '*' rm -sf $(KAFKA_SERVICES)
	@docker volume rm "$(call compose_env,COMPOSE_PROJECT_NAME)_kafka-data"
	@$(MAKE) --no-print-directory up

pull: ## Скачать/обновить образы
	@$(COMPOSE) pull

## ---------------------------------------------------------------- Состояние
ps: ## Статус контейнеров
	@$(COMPOSE) ps

logs: ## Логи всех сервисов (make logs S=kafka — по одному)
	@$(COMPOSE) logs -f --tail=100 $(S)

health: ## Показать healthcheck-статус всех сервисов
	@printf "%-20s %-12s %-10s %s\n" "SERVICE" "STATE" "HEALTH" "EXIT"; \
	$(COMPOSE) ps -a --format '{{.Service}}\t{{.State}}\t{{.Health}}\t{{.ExitCode}}' | \
		awk -F'\t' '{printf "%-20s %-12s %-10s %s\n", $$1, $$2, ($$3 == "" ? "-" : $$3), $$4}'

wait: ## Дождаться, пока все сервисы станут healthy
	@echo "==> Ожидание готовности сервисов (до $(WAIT_TIMEOUT) с)"
	@init=" $(INIT_SERVICES) "; \
	services=$$($(COMPOSE) config --services) || exit 1; \
	deadline=$$(( $$(date +%s) + $(WAIT_TIMEOUT) )); \
	while true; do \
	  pending=""; failed=""; \
	  status=$$($(COMPOSE) ps -a --format '{{.Service}}|{{.State}}|{{.Health}}|{{.ExitCode}}') || exit 1; \
	  for s in $$services; do \
	    lines=$$(grep "^$$s|" <<<"$$status"); [ -n "$$lines" ] || lines="$$s|||"; \
	    while IFS='|' read -r _ state health code; do \
	    if [[ "$$init" == *" $$s "* ]]; then \
	      case "$$state" in \
	      	exited) [ "$$code" = 0 ] || failed="$$failed $$s(код $$code)";; \
	     	*) pending="$$pending $$s";; \
	      esac; \
	    else \
	      case "$$state/$$health" in \
	      	running/healthy) ;; \
	     	running/) [[ " $(NO_HEALTHCHECK_SERVICES) " == *" $$s "* ]] || failed="$$failed $$s(нет healthcheck)" ;; \
	    	exited/*|dead/*) failed="$$failed $$s($$state)" ;; \
	   		*) pending="$$pending $$s" ;; \
	   	  esac; \
	   	fi; \
	    done <<<"$$lines"; \
	  done; \
	  if [ -n "$$failed" ]; then echo "!!! Ошибка: $$failed"; $(MAKE) --no-print-directory health; exit 1; fi; \
	  if [ -z "$$pending" ]; then echo "==> Все сервисы healthy, init-задачи завершены с кодом 0"; break; fi; \
	  if [ $$(date +%s) -ge $$deadline ]; then \
	    echo "!!! Не дождались:$$pending"; $(MAKE) --no-print-directory health; exit 1; fi; \
	  echo "    ждём:$$pending"; sleep 10; \
	done

urls: ## Показать адреса всех сервисов
	@env=$$($(COMPOSE) config --environment); v() { sed -n "s/^$$1=//p" <<<"$$env"; }; \
	echo ""; \
	echo "  Сервис                    URL"; \
	echo "  ------------------------  ------------------------------------------------"; \
	port=$$($(COMPOSE) port events-collector-service 8080 2>/dev/null | head -1 | sed 's/.*://'); \
	echo "  events-collector-service  http://localhost:$${port:-<не запущен>}/actuator/health  (/actuator/prometheus; порт из диапазона $$(v EVENTS_COLLECTOR_PORTS))"; \
	dport=$$($(COMPOSE) port device-collector-service 8080 2>/dev/null | head -1 | sed 's/.*://'); \
    echo "  device-collector-service  http://localhost:$${dport:-<не запущен>}/actuator/health  (GET /api/v1/devices/{deviceId}; порт из диапазона $$(v DEVICE_COLLECTOR_PORTS))"; \
    echo "  ShardingSphere-Proxy      postgresql://localhost:$$(v SHARDING_PROXY_PORT)/devices  (make proxy-sql, make shard-of ID=<deviceId>)"; \
	echo "  Kafka                     localhost:$$(v KAFKA_EXTERNAL_PORT)"; \
	echo "  Schema Registry           http://localhost:$$(v SCHEMA_REGISTRY_PORT)"; \
	echo "  ClickHouse                http://localhost:$$(v CLICKHOUSE_HTTP_PORT)  (native: $$(v CLICKHOUSE_NATIVE_PORT))"; \
	echo "  Redis                     redis://localhost:$$(v REDIS_PORT)"; \
	echo "  Nexus                     http://localhost:$$(v NEXUS_PORT)  (maven-public: /repository/maven-public/)"; \
	echo "  --- профиль tools"; \
	echo "  Kafka UI                  http://localhost:$$(v KAFKA_UI_PORT)"; \
	echo "  --- профиль observability"; \
	echo "  Grafana                   http://localhost:$$(v GRAFANA_PORT)"; \
	echo "  Mimir (метрики)           только сеть compose: mimir:$$(v MIMIR_PORT); читает Grafana (источник prometheus)"; \
	echo "  Loki                      http://localhost:$$(v LOKI_PORT)"; \
	echo "  Tempo                     http://localhost:$$(v TEMPO_HTTP_PORT)  (OTLP: $$(v TEMPO_OTLP_GRPC_PORT)/$$(v TEMPO_OTLP_HTTP_PORT))"; \
	echo "  Alloy                     http://localhost:$$(v ALLOY_PORT)"; \
	echo "  kafka-exporter            http://localhost:$$(v KAFKA_EXPORTER_PORT)/metrics"; \
	echo "  Proxy и шарды (метрики)   только сеть compose: shardingsphere-proxy:9090, postgres-exporter-shard-N[-replica]:9187 (собирает Alloy)"; \
	echo "  --- профиль platform"; \
	echo "  PostgreSQL                postgresql://localhost:$$(v POSTGRES_PORT)/$$(v POSTGRES_DB)"; \
	echo "  postgres-exporter         http://localhost:$$(v POSTGRES_EXPORTER_PORT)/metrics"; \
	echo "  MinIO API                 http://localhost:$$(v MINIO_API_PORT)"; \
	echo "  MinIO Console             http://localhost:$$(v MINIO_CONSOLE_PORT)"; \
	echo "  Keycloak                  http://localhost:$$(v KEYCLOAK_PORT)"; \
	echo "  Camunda                   http://localhost:$$(v CAMUNDA_PORT)/camunda"; \
	echo ""

## ------------------------------------------------------------------ Клиенты
psql: ## Открыть psql в контейнере postgres
	@$(COMPOSE) exec postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'

redis-cli: ## Открыть redis-cli к текущему основному узлу (адрес узнаётся у Sentinel)
	@m=$$($(COMPOSE) exec -T redis-sentinel-1 redis-cli -p 26379 sentinel get-master-addr-by-name $(call compose_env,REDIS_SENTINEL_MASTER) | sed -n 1p | tr -d '\r'); \
	[ -n "$$m" ] || { echo "!!! Sentinel не знает основной узел"; exit 1; }; \
	$(COMPOSE) exec redis redis-cli -h "$$m"

minio-check: ## Проверить MinIO: права учёток по бакетам и префиксам, сроки ILM, Object Lock и условную запись в failed-events (config/minio/check.sh)
	@COMPOSE_CMD="$(COMPOSE)" $(INFRA_DIR)/config/minio/check.sh

minio-ilm-expiry-check: ## Разовая проверка удаления версий ILM (R27): STEP=start поднимает одноразовый MinIO, STEP=verify проверяет и убирает его (config/minio/ilm-expiry-check.sh)
	@case "$(STEP)" in start|verify) $(INFRA_DIR)/config/minio/ilm-expiry-check.sh $(STEP) ;; *) echo "Использование: make minio-ilm-expiry-check STEP=start|verify" >&2; exit 1 ;; esac

obs-check: ## Проверить наблюдаемость: источники Grafana, все PromQL дашбордов, up{job}, объекты Mimir, Loki и Tempo в MinIO (config/observability/check.sh)
	@COMPOSE_CMD="$(COMPOSE) --profile observability" $(INFRA_DIR)/config/observability/check.sh

clickhouse-cli: ## Открыть clickhouse-client
	@$(COMPOSE) exec clickhouse sh -c 'exec clickhouse-client --user "$$CLICKHOUSE_USER" --password "$$CLICKHOUSE_PASSWORD"'

topics: ## Описание топиков Kafka (разделы, cleanup, policy)
	@$(COMPOSE) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:$(call compose_env,KAFKA_INTERNAL_PORT) --describe --exclude-internal

## ------------------------------------------------------------ Реестр устройств
proxy-sql: ## psql к логической базе devices через ShardingSphere-Proxy (SQL="..." - выполнить и выйти)
	@$(INFRA_DIR)/config/shardingsphere/proxy-sql.sh $(if $(SQL),-c "$(SQL)")

shard-of: ## На какой шард попадает устройство: make shard-of ID=<deviceId> (PREVIEW в Proxy)
	@[ -n "$(ID)" ] || { echo "Укажите устройство: make shard-of ID=<deviceId>"; exit 1; }
	@$(INFRA_DIR)/config/shardingsphere/proxy-sql.sh -c "PREVIEW SELECT * FROM devices WHERE device_id = '$(ID)'"

replication-status: ## Репликация шардов: клиенты и слоты на шардах, режим и приёмник WAL на репликах (код 1 при сбое)
	@COMPOSE_CMD="$(COMPOSE)" bash $(INFRA_DIR)/config/postgres/replication-status.sh

shard-backup: ## Копия каждого шарда с его реплики без остановки сервисов (backups/<время>/, manifest: SHA-256, offset Kafka)
	@$(INFRA_DIR)/config/postgres/shard-backup.sh

shard-restore: ## УДАЛЯЕТ данные шардов и восстанавливает из копии: make shard-restore CONFIRM=yes [BACKUP=backups/<время>] или FROM=minio [BACKUP=<метка>]
	@$(INFRA_DIR)/config/postgres/shard-restore.sh $(if $(filter yes,$(CONFIRM)),--yes) $(if $(filter minio,$(FROM)),--from-minio) $(BACKUP)

backup: ## Копии PostgreSQL и ClickHouse в MinIO сейчас (то же, что делает cron backup-runner); сбой одной копии не отменяет другую
	@rc=0; \
	$(COMPOSE) exec -T backup-runner /opt/backup-runner/backup-postgres.sh || rc=1; \
	$(COMPOSE) exec -T backup-runner /opt/backup-runner/backup-clickhouse.sh || rc=1; \
	exit $$rc

backup-list: ## Метки копий в MinIO: backups/postgres/ и backups/clickhouse/ (завершённые - с manifest.txt)
	@$(COMPOSE) exec -T backup-runner sh -c '. /etc/backup.env; \
	  MC_HOST_pg="http://$${BACKUP_POSTGRES_S3_ACCESS_KEY}:$${BACKUP_POSTGRES_S3_SECRET_KEY}@minio:9000"; \
	  MC_HOST_ch="http://$${BACKUP_CLICKHOUSE_S3_ACCESS_KEY}:$${BACKUP_CLICKHOUSE_S3_SECRET_KEY}@minio:9000"; export MC_HOST_pg MC_HOST_ch; \
	  for kind in postgres:pg clickhouse:ch; do d=$${kind%%:*}; a=$${kind##*:}; echo "== backups/$$d/"; \
	    mc ls "$$a/$$MINIO_BUCKET_BACKUPS/$$d/" | awk "{print \$$NF}" | tr -d "/" | sort; done'

clickhouse-restore: ## Восстановить базу ClickHouse из копии в MinIO: make clickhouse-restore BACKUP=<метка> [CONFIRM=yes - заменить существующую базу]
	@[ -n "$(BACKUP)" ] || { echo "Укажите метку копии: make clickhouse-restore BACKUP=<метка> (метки - make backup-list)"; exit 1; }
	@$(COMPOSE) exec -T $(if $(filter yes,$(CONFIRM)),-e RESTORE_CONFIRM=yes) backup-runner /opt/backup-runner/restore-clickhouse.sh "$(BACKUP)"

backup-check: ## УДАЛЯЕТ данные шардов и ClickHouse проекта и восстанавливает из MinIO: make backup-check CONFIRM=yes (config/backup-runner/check.sh)
	@COMPOSE_CMD="$(COMPOSE)" BACKUP_CHECK_CONFIRM="$(filter yes,$(CONFIRM))" MAKE="$(MAKE)" $(INFRA_DIR)/config/backup-runner/check.sh

## ----------------------------------------------------------------- Проверки
check: ## Проверить корректность docker-compose.yaml
	@$(COMPOSE_BASE) --profile '*' config --quiet && echo "docker-compose.yaml — OK"
	@$(COMPOSE_BASE) -f $(INFRA_DIR)/docker-compose.local.yaml --profile '*' config --quiet && echo "docker-compose.local.yaml — OK"

## ----------------------------------------------------------------- events-collector-service
check-local: ## Быстрая проверка поднятого стенда (scripts/check-local.sh)
	@$(SERVICE_DIR)/scripts/check-local.sh

test: ## Модульные тесты сервиса (Docker не нужен)
	@$(GRADLE) $(SERVICE_PROJ):test

integration-test: ## Интеграционные тесты сервиса (Testcontainers, нужен Docker)
	@$(GRADLE) $(SERVICE_PROJ):integrationTest

coverage: ## Все тесты + проверка порога покрытия 70% + HTML-отчет
	@$(GRADLE) $(SERVICE_PROJ):check && echo "Отчет: $(SERVICE_DIR)/build/reports/jacoco/test/html/index.html"

## ----------------------------------------------------------------- device-collector-service (реестр устройств)
dcs-test: ## Модульные тесты device-collector-service (Docker не нужен)
	@$(GRADLE) $(DCS_PROJ):test

dcs-it: ## Интеграционные тесты device-collector-service (Testcontainers, нужен Docker)
	@$(GRADLE) $(DCS_PROJ):integrationTest

dcs-coverage: ## Все тесты device-collector-service + порог покрытия 70% + HTML-отчёт
	@$(GRADLE) $(DCS_PROJ):check && echo "Отчёт: $(DCS_DIR)/build/reports/jacoco/test/html/index.html"

dcs-quick-check: ## Быстрая проверка поднятого стенда: устройство сохраняется на ожидаемом шарде (scripts/quick-check.sh)
	@$(DCS_DIR)/scripts/quick-check.sh

## ----------------------------------------------------------------- device-service (API устройств)
ds-test: ## Модульные тесты device-service (Docker не нужен)
	@$(GRADLE) $(DS_PROJ):test

ds-it: ## Интеграционные тесты device-service (Testcontainers, нужен Docker)
	@$(GRADLE) $(DS_PROJ):integrationTest

ds-coverage: ## Все тесты device-service + порог покрытия + HTML-отчёт
	@$(GRADLE) $(DS_PROJ):check && echo "Отчёт: $(DS_DIR)/build/reports/jacoco/test/html/index.html"

ds-quick-check: ## Быстрая проверка поднятого стенда: токен, CRUD через REST, данные в реплике за 5 с, 401 без токена (scripts/quick-check.sh)
	@$(DS_DIR)/scripts/quick-check.sh

## ----------------------------------------------------------- device-service-client (клиент API)
ds-client-check: ## Сборка и тесты клиента device-service (без публикации)
	@$(GRADLE) $(DS_CLIENT_PROJ):build
ds-client-release: ## Публикация клиента device-service в Nexus (необратимо: выпущенная версия не перезаписывается)
	@$(DS_CLIENT_DIR)/scripts/publish.sh

## ----------------------------------------------------------- failed-events-processor (архив ошибок)
fep-quick-check: ## Быстрая проверка поднятого стенда: ошибки событий, устройств и мусор доходят до объектов в MinIO (scripts/quick-check.sh)
	@$(FEP_DIR)/scripts/quick-check.sh

failed-replay: ## Вернуть один объект из MinIO в исходную тему: make failed-replay KEY=2026/11/23/failed-events-0-113.json (scripts/replay.sh, ADR-0019)
	@test -n "$(KEY)" || { echo "Укажите ключ объекта: make failed-replay KEY=<yyyy>/<MM>/<dd>/failed-events-<раздел>-<смещение>.json"; exit 1; }
	@$(FEP_DIR)/scripts/replay.sh "$(KEY)"

failed-replay-test: ## Проверка возврата на поднятом стенде: байты, заголовки, повтор, неизвестный ключ, нечитаемая запись (scripts/replay-test.sh)
	@$(FEP_DIR)/scripts/replay-test.sh

## ----------------------------------------------------------- event-service (события)
event-test: ## Модульные тесты event-service (Docker не нужен)
	@$(GRADLE) $(EVENT_SERVICE_PROJ):test

event-it: ## Интеграционные тесты event-service (Testcontainers, нужен Docker)
	@$(GRADLE) $(EVENT_SERVICE_PROJ):integrationTest

event-coverage: ## Все тесты event-service + порог покрытия 70 % + HTML-отчёт
	@$(GRADLE) $(EVENT_SERVICE_PROJ):check && echo "Отчёт: $(EVENT_SERVICE_DIR)/build/reports/jacoco/test/html/index.html"

## ----------------------------------------------------------- api-orchestrator (оркестрация)
orchestrator-test: ## Модульные тесты api-orchestrator (Docker не нужен)
	@$(GRADLE) $(ORCHESTRATOR_PROJ):test

orchestrator-it: ## Интеграционные тесты api-orchestrator (Testcontainers, нужен Docker)
	@$(GRADLE) $(ORCHESTRATOR_PROJ):integrationTest

orchestrator-coverage: ## Все тесты api-orchestrator + порог покрытия 70 % + HTML-отчёт
	@$(GRADLE) $(ORCHESTRATOR_PROJ):check && echo "Отчёт: $(ORCHESTRATOR_DIR)/build/reports/jacoco/test/html/index.html"

orchestration-quick-check: ## Сквозная быстрая проверка оркестрации (scripts/orchestration-quick-check.sh)
	@python3 "$(INFRA_DIR)/scripts/orchestration-quick-check-env.py" "$(ENV_FILE)" "$(COMPOSE_FILE)"

## ----------------------------------------------------------- avros
avros-up: ## Собрать и опубликовать avros в Nexus одноразовой задачей compose (вручную; make up не публикует; нужен nexus-up)
	@echo "==> avros: сверка со Schema Registry, сборка и публикация в Nexus"
	@$(COMPOSE) up -d --build avros-publish
	@$(COMPOSE) wait avros-publish >/dev/null || { \
	  echo "!!! avros-publish завершился с ошибкой:"; $(COMPOSE) logs --no-log-prefix --tail=30 avros-publish; exit 1; }
	@$(COMPOSE) logs --no-log-prefix avros-publish | grep '^==>'
avros-check: registry-up ## Проверить схемы avros: совместимость с последней версией в Nexus и со схемами в Schema Registry (без публикации)
	@$(ROOT_DIR)/avros/scripts/check.sh
avros-release: registry-up ## Релиз avros с хоста: совместимость (Nexus, Schema Registry) -> сборка -> публикация -> тег (нужен make nexus-up)
	@$(ROOT_DIR)/avros/scripts/publish.sh
avros-bootstrap: registry-up ## Вернуть в Nexus выпущенные версии avros из git-тегов avros/v* (нужно, если сервис закреплён на старой версии)
	@$(ROOT_DIR)/avros/scripts/bootstrap.sh
## ----------------------------------------------------------------- protos
protos-up: ## Проверить и опубликовать protos в Nexus одноразовой задачей compose (вручную; make up не публикует; нужен nexus-up)
	@echo "==> protos: проверка совместимости, сборка и публикация в Nexus"
	@$(COMPOSE) up -d --build protos-publish
	@$(COMPOSE) wait protos-publish >/dev/null || { \
	  echo "!!! protos-publish завершился с ошибкой:"; $(COMPOSE) logs --no-log-prefix --tail=30 protos-publish; exit 1; }
	@$(COMPOSE) logs --no-log-prefix protos-publish | grep '^==>'
protos-check: ## Проверить контракт protos без публикации: buf lint и buf breaking против последнего релиза в Nexus (нужен nexus-up)
	@if [ -z "$$($(COMPOSE) ps --status running -q nexus)" ]; then \
	  echo "!!! Nexus не запущен: сначала make nexus-up"; exit 1; fi
	@$(COMPOSE) run --rm --build --no-deps -T protos-publish check
## ----------------------------------------------------------------- router-manager (Go)
# Go собирается и тестируется в контейнере golang; репозиторий монтируется по тому же абсолютному пути
# (Testcontainers монтирует файлы относительно хоста). Тома кеша общие для Go-проектов платформы.
RM_DIR          := $(ROOT_DIR)/services/router-manager
RM_GO_IMAGE     := golang:1.26.11-bookworm
# Адрес Nexus для генерации: по умолчанию Nexus стенда (NEXUS_PORT из .env); одноразовая проверка переопределяет
# RM_NEXUS_URL=http://iot-rmtest-nexus:8081 RM_NETWORK=iot-rmtest-net
RM_NEXUS_URL    ?= http://host.docker.internal:$(call compose_env,NEXUS_PORT)
RM_PROTOS_VERSION ?= $(call compose_env,PROTOS_VERSION)
RM_NETWORK      ?=
RM_GO_RUN        = docker run --rm $(if $(RM_NETWORK),--network $(RM_NETWORK)) \
                   -v $(ROOT_DIR):$(ROOT_DIR) -w $(RM_DIR) -e GOFLAGS=-buildvcs=false \
                   -v iot-rm-gomod:/go/pkg/mod -v iot-rm-gobuild:/root/.cache/go-build -v iot-rm-gobin:/go/bin
RM_GEN_IF_EMPTY  = if [ -z "$$(ls -A $(RM_DIR)/internal/gen 2>/dev/null)" ]; then $(MAKE) --no-print-directory rm-generate; fi
rm-generate: ## Сгенерировать Go-код контракта в services/router-manager/internal/gen из protos-<версия> в Nexus (scripts/generate.sh)
	@echo "==> router-manager: генерация из protos-$(RM_PROTOS_VERSION) (Nexus: $(RM_NEXUS_URL))"
	@$(RM_GO_RUN) -e NEXUS_URL=$(RM_NEXUS_URL) -e PROTOS_VERSION=$(RM_PROTOS_VERSION) $(RM_GO_IMAGE) sh scripts/generate.sh
rm-test: ## Unit-тесты router-manager с -race в контейнере golang (тестам не нужны PostgreSQL и Redis; сначала rm-generate, если internal/gen пуст)
	@$(RM_GEN_IF_EMPTY)
	@echo "==> router-manager: go test -race ./..."
	@$(RM_GO_RUN) $(RM_GO_IMAGE) go test -race ./...
rm-coverage: ## Покрытие строк пакетов домена, конфигурации, проверок и наблюдаемости ≥ 70 % (scripts/coverage.sh)
	@$(RM_GEN_IF_EMPTY)
	@echo "==> router-manager: покрытие строк (порог 70 %)"
	@$(RM_GO_RUN) $(RM_GO_IMAGE) sh scripts/coverage.sh
rm-it: ## Интеграционные тесты router-manager (тег integration, Testcontainers: нужен Docker с /var/run/docker.sock)
	@$(RM_GEN_IF_EMPTY)
	@echo "==> router-manager: go test -race -tags integration ./..."
	@$(RM_GO_RUN) -v /var/run/docker.sock:/var/run/docker.sock $(RM_GO_IMAGE) go test -race -tags integration ./...
rm-emulator-up: ## Поднять эмулятор роутеров (профиль emulator, образ собирается локально) и дождаться запуска; нужен работающий router-manager
	@healthy=$$($(COMPOSE) ps --format '{{.Health}}' router-manager < /dev/null | grep -c '^healthy$$' || true); \
	[ "$$healthy" -ge 1 ] || { echo "!!! router-manager не healthy: сначала make up"; exit 1; }
	@echo "==> router-emulator: сборка и запуск (профиль emulator)"
	@$(COMPOSE) --profile emulator up -d --build --wait --no-deps router-emulator
	@$(COMPOSE) --profile emulator ps --format '{{.Service}} {{.State}}' router-emulator
rm-quick-check: ## Быстрая проверка поднятого стенда router-manager: выдача и ответ, зависшая команда, оповещение, отказ без токена (scripts/quick-check.sh)
	@$(RM_DIR)/scripts/quick-check.sh
rm-load: ## Нагрузочная проверка router-manager (FR-027) на ОДНОРАЗОВОМ стенде, очищает очередь команд: RM_LOAD_CONFIRM_DISPOSABLE=yes обязательно (scripts/load-check.sh)
	@$(RM_DIR)/scripts/load-check.sh
schemas-register: ## Зарегистрировать схемы avros в Schema Registry (FULL_TRANSITIVE) одноразовой задачей compose (Schema Registry поднимает сама)
	@echo "==> Schema Registry: регистрация схем avros"
	@$(COMPOSE) up -d --wait schema-registry >/dev/null
	@$(COMPOSE) build -q schema-register >/dev/null
	@set -o pipefail; $(COMPOSE) run -T --rm --no-deps schema-register 2>&1 | grep -v -e 'SVE' -e '^$$' \
	  || { echo "!!! schema-register завершился с ошибкой (см. вывод выше)"; exit 1; }
schemas: ## Показать зарегистрированные схемы: subject, версии, режим совместимости
	@url=http://localhost:$(call compose_env,SCHEMA_REGISTRY_PORT); \
	curl -fsS "$$url/subjects" >/dev/null || { echo "!!! Schema Registry недоступен: $$url"; exit 1; }; \
	printf "%-22s %-9s %-12s %s\n" SUBJECT VERSIONS "ID(посл.)" COMPATIBILITY; \
	for s in $$(curl -fsS "$$url/subjects" | tr -d '[]"' | tr ',' ' '); do \
	  v=$$(curl -fsS "$$url/subjects/$$s/versions" | tr -d '[]' ); \
	  id=$$(curl -fsS "$$url/subjects/$$s/versions/latest" | sed -n 's/.*"id":\([0-9]*\).*/\1/p'); \
	  c=$$(curl -sS "$$url/config/$$s" | sed -n 's/.*"compatibilityLevel":"\([A-Z_]*\)".*/\1/p'); \
	  printf "%-22s %-9s %-12s %s\n" "$$s" "$$v" "$$id" "$${c:-(глобальный)}"; \
	done


