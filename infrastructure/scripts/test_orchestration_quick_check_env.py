"""Проверка Make-входа smoke с настоящим Compose, без сетевых вызовов и запуска контейнеров."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
CREDENTIALS = {
    "KEYCLOAK_TEST_READER_USERNAME": "reader synthetic",
    "KEYCLOAK_TEST_READER_PASSWORD": 'reader $& " quoted value',
    "KEYCLOAK_TEST_UPDATER_USERNAME": "updater synthetic",
    "KEYCLOAK_TEST_UPDATER_PASSWORD": 'updater $$ ?; " & value',
}
ORIGIN = "https://localhost:18443"


class SmokeEnvironmentTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        scripts = self.root / "infrastructure/scripts"
        scripts.mkdir(parents=True)
        for relative in ("Makefile", "infrastructure/docker-compose.yaml"):
            shutil.copy2(ROOT / relative, self.root / relative)
        for script in (ROOT / "infrastructure/scripts").glob("orchestration-quick-check*"):
            shutil.copy2(script, scripts / script.name)
        expected = {**CREDENTIALS, "API_ORCHESTRATOR_ORIGIN": ORIGIN, "API_ORCHESTRATOR_PORT": "18443"}
        (scripts / "orchestration-quick-check.py").write_text(
            "import os\n"
            f"expected = {expected!r}\n"
            "mismatches = [key for key, value in expected.items() if os.environ.get(key) != value]\n"
            "assert not mismatches, 'неверный env smoke: ' + ', '.join(mismatches)\n"
            "assert os.environ['COMPOSE_PROJECT_NAME'] == 'iot-smoke-explicit'\n"
            "assert os.environ['ORCH_SMOKE_DEVICE_ID'] == 'smoke-fixture'\n"
            "assert 'ORCH_SMOKE_FAILURE' not in os.environ and 'ORCH_SMOKE_FAILURE_CONFIRM' not in os.environ\n"
            "print('SMOKE_ENV_OK')\n",
            encoding="utf-8",
        )
        self.env_file = self.root / "test.env"
        self.fixture = (ROOT / ".env.example").read_text(encoding="utf-8")
        self.write_env()

    def write_env(self, **overrides):
        values = {
            **CREDENTIALS,
            "API_ORCHESTRATOR_ORIGIN": ORIGIN,
            "API_ORCHESTRATOR_PORT": "18443",
            "COMPOSE_PROJECT_NAME": "iot-smoke-env-only",
            "ORCH_SMOKE_DEVICE_ID": "wrong-device",
            "ORCH_SMOKE_FAILURE": "event-read",
            "ORCH_SMOKE_FAILURE_CONFIRM": "iot-smoke-env-only",
            **overrides,
        }
        self.env_file.write_text(self.fixture + "\n" + "".join(f"{key}='{value}'\n" for key, value in values.items()), encoding="utf-8")

    def smoke(self, *, project="iot-smoke-explicit", env_file=None):
        environment = {k: v for k, v in os.environ.items() if k in ("PATH", "HOME", "DOCKER_CONFIG", "LANG")}
        if project is not None:
            environment["COMPOSE_PROJECT_NAME"] = project
        environment.update(ORCH_SMOKE_DEVICE_ID="smoke-fixture", ORCH_SMOKE_TARGET_VERSION="2.0.0", ORCH_SMOKE_OTHER_VERSION="1.9.0")
        result = subprocess.run(
            ["make", "orchestration-quick-check", f"ENV_FILE={env_file or self.env_file}"],
            cwd=self.root, env=environment, text=True, capture_output=True, timeout=30,
        )
        output = result.stdout + result.stderr
        self.assertTrue(all(value not in output for value in CREDENTIALS.values()), "синтетические учётные данные попали в вывод")
        return result, output

    def test_givenSelectedEnvFile_whenMakeStartsSmoke_thenExactCredentialsArrive(self):
        result, output = self.smoke()
        self.assertEqual(result.returncode, 0, output)
        self.assertIn("SMOKE_ENV_OK", output)

    def test_givenProjectOnlyInEnvFile_whenMakeStartsSmoke_thenRefuse(self):
        result, output = self.smoke(project=None)
        self.assertNotEqual(result.returncode, 0, output)
        self.assertIn("COMPOSE_PROJECT_NAME", output)
        self.assertNotIn("SMOKE_ENV_OK", output)

    def test_givenMissingEnvFile_whenMakeStartsSmoke_thenRefuse(self):
        result, output = self.smoke(env_file=self.root / "missing.env")
        self.assertNotEqual(result.returncode, 0, output)
        self.assertNotIn("SMOKE_ENV_OK", output)

    def test_givenEmptyCredential_whenMakeStartsSmoke_thenRefuse(self):
        self.write_env(KEYCLOAK_TEST_READER_PASSWORD="")
        result, output = self.smoke()
        self.assertNotEqual(result.returncode, 0, output)
        self.assertIn("KEYCLOAK_TEST_READER_PASSWORD", output)
        self.assertNotIn("SMOKE_ENV_OK", output)


if __name__ == "__main__":
    unittest.main()
