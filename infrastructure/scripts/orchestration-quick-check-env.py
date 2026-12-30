"""Передать скрипту smoke только нужные настройки из выбранного Compose env-файла."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys


CREDENTIALS = (
    "KEYCLOAK_TEST_READER_USERNAME",
    "KEYCLOAK_TEST_READER_PASSWORD",
    "KEYCLOAK_TEST_UPDATER_USERNAME",
    "KEYCLOAK_TEST_UPDATER_PASSWORD",
)


def main():
    env_file, compose_file = sys.argv[1:]
    project = os.environ.get("COMPOSE_PROJECT_NAME", "")
    if not re.fullmatch(r"iot-smoke-[a-z0-9_-]+", project):
        sys.exit("FAIL: явно задайте COMPOSE_PROJECT_NAME для отдельного проекта iot-smoke-*")

    # Compose применяет свой синтаксис env-файла и приоритет уже экспортированных переменных.
    # Не показываем stdout/stderr: в отрендеренной конфигурации есть секреты.
    try:
        rendered = subprocess.run(
            ["docker", "compose", "--env-file", env_file, "-f", compose_file,
             "-p", project, "config", "--format", "json"],
            capture_output=True, check=True, timeout=20,
        )
        services = json.loads(rendered.stdout)["services"]
        api = services["api-orchestrator"]
        auth = services["keycloak-provision"]["environment"]
        ports = [p["published"] for p in api.get("ports", ())
                 if p.get("target") == 8080 and p.get("protocol", "tcp") == "tcp"]
        values = {
            "API_ORCHESTRATOR_ORIGIN": api["environment"].get("SESSION_ORIGIN"),
            "API_ORCHESTRATOR_PORT": str(ports[0]) if len(ports) == 1 and ports[0] else None,
            **{key: auth.get(key) for key in CREDENTIALS},
        }
    except (OSError, subprocess.SubprocessError, KeyError, TypeError, ValueError):
        sys.exit("FAIL: не удалось прочитать конфигурацию Compose для smoke; проверьте ENV_FILE")

    missing = [key for key, value in values.items() if not isinstance(value, str) or not value]
    if missing:
        sys.exit("FAIL: отсутствуют настройки smoke: " + ", ".join(missing))

    # Compose экранирует доллары в выводе config, чтобы повторное чтение не интерполировало их.
    values = {key: value.replace("$$", "$") for key, value in values.items()}
    script = str(Path(__file__).with_name("orchestration-quick-check.sh"))
    os.execve("/bin/sh", ["sh", script], {**os.environ, **values})


if __name__ == "__main__":
    main()
