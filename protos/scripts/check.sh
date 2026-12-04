#!/usr/bin/env bash
# Проверка контракта protos без публикации (make protos-check, в контейнере protos-publish): buf lint и buf breaking
# против последнего релиза в Nexus. В Nexus ничего не записывает. Выход 0 - контракт можно публиковать.
# Адрес Nexus - из окружения (NEXUS_URL), buf - из PATH контейнера.
set -euo pipefail

: "${NEXUS_URL:?NEXUS_URL не задан}"
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
./gradlew --console=plain :protos:checkProtosCompatibility -PnexusUrl="${NEXUS_URL}"
