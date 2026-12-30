#!/usr/bin/env python3
"""Безопасный HTTPS smoke для публичных контрактов API-оркестратора."""
import http.cookiejar
import json
import os
import re
import secrets
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

BASE = os.environ["API_ORCHESTRATOR_ORIGIN"].rstrip("/")
PROJECT = os.environ["COMPOSE_PROJECT_NAME"]
DEVICE = os.environ["ORCH_SMOKE_DEVICE_ID"]
READER = (os.environ["KEYCLOAK_TEST_READER_USERNAME"], os.environ["KEYCLOAK_TEST_READER_PASSWORD"])
UPDATER = (os.environ["KEYCLOAK_TEST_UPDATER_USERNAME"], os.environ["KEYCLOAK_TEST_UPDATER_PASSWORD"])
TARGET = os.environ["ORCH_SMOKE_TARGET_VERSION"]
OTHER = os.environ["ORCH_SMOKE_OTHER_VERSION"]
FAILURE = os.environ.get("ORCH_SMOKE_FAILURE", "")

if not re.fullmatch(r"[A-Za-z0-9._+-]{1,64}", TARGET) or not re.fullmatch(r"[A-Za-z0-9._+-]{1,64}", OTHER):
    sys.exit("FAIL: target versions must match the documented API format")
if not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", DEVICE):
    sys.exit("FAIL: device ID contains unsupported characters")
if FAILURE not in ("", "event-read", "event-rejected"):
    sys.exit("FAIL: unknown failure scenario")
if FAILURE and os.environ.get("ORCH_SMOKE_FAILURE_CONFIRM") != PROJECT:
    sys.exit("FAIL: confirm isolated project before testing failure")

origin = BASE
ctx = ssl.create_default_context(cafile=os.environ.get("ORCH_SMOKE_CA_FILE") or None)

class SafeOpener:
    def __init__(self):
        self.jar = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.jar), urllib.request.HTTPSHandler(context=ctx))

    def call(self, method, path, payload=None, headers=None, *, retry_limit=True):
        data = None if payload is None else json.dumps(payload).encode()
        h = {"Accept": "application/json, application/problem+json, */*", "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) Firefox/134.0 orchestration-quick-check/1", **(headers or {})}
        if data is not None:
            h["Content-Type"] = "application/json"
        req = urllib.request.Request(BASE + path, data=data, headers=h, method=method)
        try:
            with self.opener.open(req, timeout=8) as r:
                raw = r.read(1024 * 1024)
                return r.status, r.headers, raw
        except urllib.error.HTTPError as e:
            raw = e.read(1024 * 1024)
            if e.code == 429 and retry_limit and method == "POST" and path.endswith("/agent-updates"):
                delay = e.headers.get("Retry-After", "")
                check(delay.isdecimal() and 1 <= int(delay) <= 60, "invalid Retry-After")
                check(decode(raw).get("code") == "RATE_LIMITED", "unexpected rate limit response")
                print("PASS 429; waiting for Retry-After before retry with the same key", flush=True)
                time.sleep(int(delay) + 1)
                return self.call(method, path, payload, headers, retry_limit=False)
            return e.code, dict(e.headers), raw
        except Exception as e:
            raise RuntimeError(f"HTTPS request failed ({type(e).__name__})") from None

    def login(self, credentials, label):
        status, headers, raw = self.call("POST", "/api/v1/session", {"username": credentials[0], "password": credentials[1]}, {"Origin": origin})
        check(status == 200, f"{label} login returned {status}")
        check(any(c.name == "__Host-session" and c.secure for c in self.jar), f"{label} secure session cookie missing")
        doc = decode(raw)
        csrf = doc.get("csrfToken")
        check(isinstance(csrf, str) and len(csrf) >= 32, f"{label} CSRF token missing/invalid")
        check("no-store" in headers.get("Cache-Control", "").lower(), f"{label} login missing no-store")
        return csrf

    def logout(self, csrf, label):
        status, headers, _ = self.call("POST", "/api/v1/session/logout", headers={"Origin": origin, "X-CSRF-Token": csrf})
        check(status == 204, f"{label} logout returned {status}")
        set_cookie = headers.get("Set-Cookie", "").lower()
        check("__host-session=" in set_cookie and "max-age=0" in set_cookie, f"{label} logout did not send cookie deletion")
        status, _, _ = self.call("GET", "/api/v1/session")
        check(status == 401, f"{label} session remains usable after logout (HTTP {status})")


def check(ok, message):
    if not ok:
        raise RuntimeError(message)


def decode(raw):
    try:
        return json.loads(raw)
    except Exception:
        return {}


def verify_orchestrator_project():
    expected_port = os.environ.get("API_ORCHESTRATOR_PORT")
    parsed = urllib.parse.urlparse(BASE)
    check(parsed.hostname in ("localhost", "127.0.0.1") and not parsed.username and not parsed.password, "local HTTPS origin required")
    if not expected_port or str(parsed.port or 443) != expected_port:
        raise RuntimeError("API_ORCHESTRATOR_PORT must match the HTTPS origin port")
    p = subprocess.run(["docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={PROJECT}", "--filter", "label=com.docker.compose.service=api-orchestrator"], text=True, capture_output=True)
    ids = [x for x in p.stdout.splitlines() if x] if p.returncode == 0 else []
    if len(ids) != 1:
        raise RuntimeError("cannot prove exactly one API orchestrator belongs to the confirmed isolated project")
    inspected = subprocess.run(["docker", "inspect", ids[0]], text=True, capture_output=True)
    try:
        item = json.loads(inspected.stdout)[0]
        labels = item["Config"]["Labels"]
        binds = item["NetworkSettings"]["Ports"]["8080/tcp"]
        owns_port = any(b.get("HostPort") == expected_port for b in (binds or []))
        if labels.get("com.docker.compose.project") != PROJECT or labels.get("com.docker.compose.service") != "api-orchestrator" or not owns_port:
            raise ValueError()
    except Exception:
        raise RuntimeError("Docker labels/port do not prove API endpoint ownership; refusing to run") from None


def managed_read_failure():
    """Pause only an explicitly named isolated project's event-service, always unpause."""
    if os.environ.get("ORCH_SMOKE_FAILURE_CONFIRM") != PROJECT:
        raise RuntimeError("managed failure requires ORCH_SMOKE_FAILURE_CONFIRM to equal the isolated project")
    p = subprocess.run(["docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={PROJECT}", "--filter", "label=com.docker.compose.service=event-service"], text=True, capture_output=True)
    if p.returncode != 0:
        raise RuntimeError("cannot inspect Docker project safely")
    ids = [x for x in p.stdout.splitlines() if x]
    if len(ids) != 1:
        raise RuntimeError("expected exactly one event-service container in the confirmed project")
    inspect = subprocess.run(["docker", "inspect", ids[0]], text=True, capture_output=True)
    try:
        item = json.loads(inspect.stdout)[0]
        labels = item["Config"]["Labels"]
        if labels.get("com.docker.compose.project") != PROJECT or labels.get("com.docker.compose.service") != "event-service":
            raise ValueError()
    except Exception:
        raise RuntimeError("Docker labels do not prove target ownership; refusing fault injection") from None
    paused = subprocess.run(["docker", "pause", ids[0]], capture_output=True)
    if paused.returncode != 0:
        raise RuntimeError("could not pause confirmed event-service")
    try:
        s, _, raw = reader.call("GET", f"/api/v1/devices/{urllib.parse.quote(DEVICE, safe='')}/with-events?from=2020-01-01T00%3A00%3A00Z&to=2020-01-02T00%3A00%3A00Z&limit=1")
        doc = decode(raw)
        check(s == 200, f"managed partial read returned HTTP {s}")
        check(doc.get("device", {}).get("deviceId") == DEVICE, "managed partial read did not preserve device card")
        check(doc.get("eventsStatus") == "UNAVAILABLE" and doc.get("events") is None, "managed failure did not return explicit unavailable events")
        print("PASS managed event-service failure produced a partial device response")
    finally:
        resumed = subprocess.run(["docker", "unpause", ids[0]], capture_output=True)
        if resumed.returncode != 0:
            raise RuntimeError("CRITICAL: event-service recovery failed; run docker unpause for the confirmed container")
        state = subprocess.run(["docker", "inspect", "--format", "{{.State.Paused}}", ids[0]], text=True, capture_output=True)
        if state.returncode != 0 or state.stdout.strip() != "false":
            raise RuntimeError("CRITICAL: event-service is not confirmed running after restoration")
        print("PASS managed failure removed; confirmed event-service is unpaused")


reader = SafeOpener()
updater = SafeOpener()
try:
    verify_orchestrator_project()
    print("Running HTTPS session, authorization, read and idempotency checks (secrets are never printed).")
    rcsrf = reader.login(READER, "reader")
    s, _, raw = reader.call("GET", f"/api/v1/devices/{urllib.parse.quote(DEVICE, safe='')}")
    check(s == 200 and decode(raw).get("deviceId") == DEVICE, f"reader device read returned HTTP {s}")
    s, _, _ = reader.call("POST", f"/api/v1/devices/{urllib.parse.quote(DEVICE, safe='')}/agent-updates", {"targetVersion": TARGET}, {"Origin": origin, "X-CSRF-Token": rcsrf, "Idempotency-Key": "reader-denied-" + secrets.token_hex(8)})
    check(s == 403, f"reader without agents.update expected 403, got {s}")
    print("PASS reader role and CSRF-protected denial")
    if FAILURE == "event-read":
        managed_read_failure()
    s, _, raw = reader.call("GET", f"/api/v1/devices/{urllib.parse.quote(DEVICE, safe='')}/with-events?from=2020-01-01T00%3A00%3A00Z&to=2020-01-02T00%3A00%3A00Z&limit=1")
    doc = decode(raw)
    check(s == 200 and doc.get("device", {}).get("deviceId") == DEVICE and doc.get("eventsStatus") == "AVAILABLE", f"composite read not available (HTTP {s})")
    reader.logout(rcsrf, "reader")
    print("PASS composite read, reader logout and session revocation")
    ucsrf = updater.login(UPDATER, "updater")
    s, _, _ = updater.call("POST", f"/api/v1/devices/{urllib.parse.quote(DEVICE, safe='')}/agent-updates", {"targetVersion": TARGET}, {"Origin": origin, "X-CSRF-Token": "invalid-csrf-token", "Idempotency-Key": "bad-csrf-" + secrets.token_hex(8)})
    check(s == 403, f"invalid CSRF token expected 403, got {s}")
    s, _, _ = updater.call("POST", f"/api/v1/devices/{urllib.parse.quote(DEVICE, safe='')}/agent-updates", {"targetVersion": TARGET}, {"Origin": "https://not-the-origin.invalid", "X-CSRF-Token": ucsrf, "Idempotency-Key": "bad-origin-" + secrets.token_hex(8)})
    check(s == 403, f"cross-origin request expected 403, got {s}")
    key = "orch-smoke-" + secrets.token_hex(12)
    path = f"/api/v1/devices/{urllib.parse.quote(DEVICE, safe='')}/agent-updates"
    headers = {"Origin": origin, "X-CSRF-Token": ucsrf, "Idempotency-Key": key}
    s1, h1, b1 = updater.call("POST", path, {"targetVersion": TARGET}, headers)
    check(s1 == 202, f"start expected 202, got {s1}")
    first = decode(b1)
    op = first.get("operationId")
    check(isinstance(op, str) and op, "accepted response missing operationId")
    check(h1.get("Location") == f"/api/v1/agent-updates/{op}" or h1.get("Location", "").endswith("/" + op), "accepted response Location does not identify operation")
    s2, _, b2 = updater.call("POST", path, {"targetVersion": TARGET}, headers)
    second = decode(b2)
    check(s2 == 202 and second.get("operationId") == op, f"exact retry did not return same operation (HTTP {s2})")
    s3, _, _ = updater.call("POST", path, {"targetVersion": OTHER}, headers)
    check(s3 == 409, f"same-key changed payload expected 409, got {s3}")
    s4, _, b4 = updater.call("GET", f"/api/v1/agent-updates/{urllib.parse.quote(op, safe='')}")
    check(s4 == 200 and decode(b4).get("operationId") == op, f"status read failed (HTTP {s4})")
    print("PASS updater start, same-key deduplication, changed-payload conflict and status")
    updater.logout(ucsrf, "updater")
    print("PASS updater logout and session revocation")
    csrf = updater.login(UPDATER, "updater")
    for _ in range(45):
        s, _, raw = updater.call("GET", f"/api/v1/agent-updates/{urllib.parse.quote(op, safe='')}")
        check(s == 200, f"operation after login returned HTTP {s}")
        status = decode(raw).get("status")
        if status in ("SUCCEEDED", "FAILED", "MANUAL_REVIEW", "ROLLED_BACK"):
            break
        time.sleep(1)
    updater.logout(csrf, "updater")
    expected = "ROLLED_BACK" if FAILURE == "event-rejected" else "SUCCEEDED"
    check(status == expected, f"expected {expected}, got {status}")
    print(f"PASS {expected} after logout")
except Exception as e:
    print(f"FAIL: {e}", file=sys.stderr)
    sys.exit(1)
