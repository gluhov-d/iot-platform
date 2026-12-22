#!/usr/bin/env python3
"""Идемпотентно дополняет realm iot-platform в работающем Keycloak."""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


REALM = "iot-platform"
AUDIENCES = ("device-service", "event-service", "router-manager")
ROLE_SETS = {
    "device-service": ("devices.read", "devices.agent.read", "devices.agent.write", "devices.write"),
    "event-service": ("events.read", "events.write"),
    "router-manager": ("commands.read", "commands.write"),
}
SERVICE_ROLES = {
    "device-service": ("devices.read", "devices.agent.read", "devices.agent.write"),
    "event-service": ("events.read", "events.write"),
    "router-manager": ("commands.read", "commands.write"),
}


class ProvisioningError(RuntimeError):
    pass


def required_env(name: str) -> str:
    value = os.environ.get(name, "")
    if not value:
        raise ProvisioningError(f"Не задана обязательная переменная окружения: {name}")
    return value


BASE_URL = required_env("KEYCLOAK_BASE_URL").rstrip("/")
ADMIN = required_env("KEYCLOAK_ADMIN")
ADMIN_PASSWORD = required_env("KEYCLOAK_ADMIN_PASSWORD")
BFF_SECRET = required_env("KEYCLOAK_ORCHESTRATOR_BFF_SECRET")
INTERNAL_SECRET = required_env("KEYCLOAK_ORCHESTRATOR_INTERNAL_SECRET")
USERS = (
    (required_env("KEYCLOAK_TEST_READER_USERNAME"), required_env("KEYCLOAK_TEST_READER_PASSWORD"), "devices.read"),
    (required_env("KEYCLOAK_TEST_UPDATER_USERNAME"), required_env("KEYCLOAK_TEST_UPDATER_PASSWORD"), "agents.update"),
)


def request(method: str, path: str, *, data: Any = None, token: str | None = None,
            form: dict[str, str] | None = None) -> tuple[int, Any, dict[str, str]]:
    headers = {"Accept": "application/json"}
    body = None
    if form is not None:
        body = urllib.parse.urlencode(form).encode("utf-8")
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    elif data is not None:
        body = json.dumps(data, separators=(",", ":")).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(BASE_URL + path, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=20) as response:
            raw = response.read()
            result = json.loads(raw) if raw and "json" in response.headers.get("Content-Type", "") else None
            return response.status, result, dict(response.headers.items())
    except urllib.error.HTTPError as error:
        # Не печатаем тело ответа: в ошибке провайдера могут оказаться чувствительные данные.
        raise ProvisioningError(f"Keycloak Admin API: {method} {path} вернул HTTP {error.code}") from None
    except (urllib.error.URLError, TimeoutError) as error:
        raise ProvisioningError(f"Не удалось обратиться к Keycloak: {type(error).__name__}") from None


def api(method: str, path: str, *, data: Any = None) -> Any:
    status, result, _ = request(method, f"/admin/realms/{REALM}{path}", data=data, token=TOKEN)
    if status not in (200, 201, 204):
        raise ProvisioningError(f"Keycloak Admin API: {method} {path} вернул HTTP {status}")
    return result


def token_for_admin() -> str:
    _, result, _ = request(
        "POST", "/realms/master/protocol/openid-connect/token",
        form={"grant_type": "password", "client_id": "admin-cli", "username": ADMIN, "password": ADMIN_PASSWORD},
    )
    if not isinstance(result, dict) or not result.get("access_token"):
        raise ProvisioningError("Keycloak не выдал административный access token")
    return result["access_token"]


def find_client(client_id: str) -> dict[str, Any] | None:
    query = urllib.parse.urlencode({"clientId": client_id})
    result = api("GET", f"/clients?{query}")
    if not isinstance(result, list) or len(result) > 1:
        raise ProvisioningError(f"Неоднозначный clientId: {client_id}")
    return result[0] if result else None


def ensure_client(client_id: str, secret: str, *, service_account: bool,
                  default_scopes: list[str], optional_scopes: list[str] | None = None) -> str:
    current = find_client(client_id)
    rep = current or {"clientId": client_id, "protocol": "openid-connect"}
    rep.update({
        "enabled": True,
        "publicClient": False,
        "standardFlowEnabled": False,
        "implicitFlowEnabled": False,
        "directAccessGrantsEnabled": not service_account,
        "serviceAccountsEnabled": service_account,
        "secret": secret,
        "fullScopeAllowed": False,
        "defaultClientScopes": default_scopes,
        "optionalClientScopes": optional_scopes or [],
    })
    if client_id == "api-orchestrator-bff":
        rep["protocolMappers"] = [{
            "name": "browser-audience", "protocol": "openid-connect",
            "protocolMapper": "oidc-audience-mapper",
            "config": {"included.custom.audience": client_id, "access.token.claim": "true", "id.token.claim": "false"},
        }]
    if current is None:
        api("POST", "/clients", data=rep)
    else:
        api("PUT", f"/clients/{current['id']}", data=rep)
    refreshed = find_client(client_id)
    if refreshed is None:
        raise ProvisioningError(f"Не удалось прочитать client после upsert: {client_id}")
    return refreshed["id"]


def ensure_resource_client(client_id: str) -> str:
    current = find_client(client_id)
    if current is None:
        rep = {
            "clientId": client_id, "protocol": "openid-connect", "enabled": True,
            "publicClient": False, "standardFlowEnabled": False,
            "implicitFlowEnabled": False, "directAccessGrantsEnabled": False,
            "serviceAccountsEnabled": False,
        }
        if client_id == "event-service":
            rep["bearerOnly"] = True
        api("POST", "/clients", data=rep)
        current = find_client(client_id)
    if current is None:
        raise ProvisioningError(f"Не удалось создать resource client: {client_id}")
    return current["id"]


def ensure_realm_role(name: str) -> dict[str, Any]:
    path = f"/roles/{urllib.parse.quote(name, safe='')}"
    try:
        role = api("GET", path)
        if not isinstance(role, dict):
            raise ProvisioningError(f"Некорректная роль: {name}")
        return role
    except ProvisioningError as error:
        if "HTTP 404" not in str(error):
            raise
    api("POST", "/roles", data={"name": name})
    role = api("GET", path)
    if not isinstance(role, dict):
        raise ProvisioningError(f"Не удалось прочитать созданную роль: {name}")
    return role


def ensure_client_role(client_id: str, name: str) -> dict[str, Any]:
    query = urllib.parse.urlencode({"search": name})
    roles = api("GET", f"/clients/{client_id}/roles?{query}")
    for role in roles or []:
        if role.get("name") == name:
            return role
    api("POST", f"/clients/{client_id}/roles", data={"name": name})
    roles = api("GET", f"/clients/{client_id}/roles?{query}")
    for role in roles or []:
        if role.get("name") == name:
            return role
    raise ProvisioningError(f"Не удалось создать роль клиента: {name}")


def ensure_scope(name: str, audience: str, resource_client_id: str) -> str:
    scopes = api("GET", "/client-scopes")
    matches = [item for item in scopes if item.get("name") == name]
    if len(matches) > 1:
        raise ProvisioningError(f"Дублируется client scope: {name}")
    if matches:
        scope = matches[0]
    else:
        api("POST", "/client-scopes", data={"name": name, "protocol": "openid-connect"})
        scopes = api("GET", "/client-scopes")
        scope = next((item for item in scopes if item.get("name") == name), None)
        if scope is None:
            raise ProvisioningError(f"Не удалось создать client scope: {name}")
    scope_id = scope["id"]
    mappers = api("GET", f"/client-scopes/{scope_id}/protocol-mappers/models") or []
    desired = (
        {
            "name": f"{audience}-audience", "protocol": "openid-connect",
            "protocolMapper": "oidc-audience-mapper",
            "config": {"included.custom.audience": audience, "access.token.claim": "true", "id.token.claim": "false"},
        },
        {
            "name": f"{audience}-roles", "protocol": "openid-connect",
            "protocolMapper": "oidc-usermodel-client-role-mapper",
            "config": {
                "usermodel.clientRoleMapping.clientId": audience,
                "claim.name": f"resource_access.{audience}.roles",
                "multivalued": "true", "jsonType.label": "String", "access.token.claim": "true",
                "id.token.claim": "false",
            },
        },
    )
    for mapper in desired:
        existing = [item for item in mappers if item.get("name") == mapper["name"]]
        if len(existing) > 1:
            raise ProvisioningError(f"Дублируется mapper {mapper['name']} в scope {name}")
        if existing:
            updated = dict(mapper, id=existing[0]["id"])
            api("PUT", f"/client-scopes/{scope_id}/protocol-mappers/models/{existing[0]['id']}", data=updated)
        else:
            api("POST", f"/client-scopes/{scope_id}/protocol-mappers/models", data=mapper)
    return scope_id


def attach_optional_scope(client_id: str, scope_id: str) -> None:
    # Endpoint PUT идемпотентно привязывает client scope к клиенту.
    api("PUT", f"/clients/{client_id}/optional-client-scopes/{scope_id}")


def set_client_roles(user_id: str, client_id: str, desired_roles: list[dict[str, Any]]) -> None:
    current = api("GET", f"/users/{user_id}/role-mappings/clients/{client_id}") or []
    desired_names = {role["name"] for role in desired_roles}
    stale = [role for role in current if role.get("name") not in desired_names]
    if stale:
        api("DELETE", f"/users/{user_id}/role-mappings/clients/{client_id}", data=stale)
    if desired_roles:
        api("POST", f"/users/{user_id}/role-mappings/clients/{client_id}", data=desired_roles)


def ensure_user(username: str, password: str, role: dict[str, Any], managed_roles: list[dict[str, Any]]) -> None:
    query = urllib.parse.urlencode({"exact": "true", "username": username})
    users = api("GET", f"/users?{query}")
    if len(users) > 1:
        raise ProvisioningError("Keycloak вернул неоднозначного пользователя")
    rep = {"username": username, "enabled": True, "emailVerified": True, "requiredActions": [],
           "email": f"{username}@example.invalid", "firstName": "Platform", "lastName": "Test"}
    if users:
        user_id = users[0]["id"]
        current = api("GET", f"/users/{user_id}")
        if any(current.get(field) != rep[field] for field in ("email", "firstName", "lastName")):
            raise ProvisioningError("Имя тестовой записи занято неуправляемым пользователем")
        # Не сбрасываем пароль существующей записи и не меняем роли без подтверждения доступа.
        request("POST", f"/realms/{REALM}/protocol/openid-connect/token", form={
            "grant_type": "password", "client_id": "api-orchestrator-bff", "client_secret": BFF_SECRET,
            "username": username, "password": password})
    else:
        rep["credentials"] = [{"type": "password", "value": password, "temporary": False}]
        api("POST", "/users", data=rep)
        users = api("GET", f"/users?{query}")
        if len(users) != 1:
            raise ProvisioningError("Не удалось прочитать созданного тестового пользователя")
        user_id = users[0]["id"]
    stale = [candidate for candidate in managed_roles if candidate["name"] != role["name"]]
    if stale:
        api("DELETE", f"/users/{user_id}/role-mappings/realm", data=stale)
    api("POST", f"/users/{user_id}/role-mappings/realm", data=[role])


def provision() -> None:
    global TOKEN
    TOKEN = token_for_admin()

    # Сначала создать resource clients и роли, чтобы audience scopes ссылались на реальные клиенты.
    resource_ids: dict[str, str] = {}
    for audience in AUDIENCES:
        resource_ids[audience] = ensure_resource_client(audience)
        for role_name in ROLE_SETS[audience]:
            ensure_client_role(resource_ids[audience], role_name)

    realm_roles = {name: ensure_realm_role(name) for name in ("devices.read", "agents.update")}
    bff_id = ensure_client("api-orchestrator-bff", BFF_SECRET, service_account=False,
                  default_scopes=["basic", "platform-roles"])
    api("POST", f"/clients/{bff_id}/scope-mappings/realm", data=list(realm_roles.values()))
    internal_id = ensure_client("api-orchestrator-internal", INTERNAL_SECRET, service_account=True,
                                default_scopes=["basic", "service_account"],
                                optional_scopes=[f"access-{audience}" for audience in AUDIENCES])

    for audience in AUDIENCES:
        scope_id = ensure_scope(f"access-{audience}", audience, audience)
        attach_optional_scope(internal_id, scope_id)

    # Связываем уже созданный service account с минимальными ролями каждого API.
    service_account = api("GET", f"/clients/{internal_id}/service-account-user")
    service_user_id = service_account.get("id") if isinstance(service_account, dict) else None
    if not service_user_id:
        raise ProvisioningError("У internal client отсутствует service-account user")
    for audience in AUDIENCES:
        roles = [ensure_client_role(resource_ids[audience], role_name) for role_name in SERVICE_ROLES[audience]]
        set_client_roles(service_user_id, resource_ids[audience], roles)
        api("POST", f"/clients/{internal_id}/scope-mappings/clients/{resource_ids[audience]}", data=roles)

    # Тестовые записи соответствуют разделению reader/updater из интеграционных сценариев.
    managed_realm_roles = list(realm_roles.values())
    for username, password, role_name in USERS:
        ensure_user(username, password, realm_roles[role_name], managed_realm_roles)

    print("Realm iot-platform дополнен: клиенты, роли, 3 audience scopes и тестовые пользователи сверены.")


if __name__ == "__main__":
    try:
        provision()
    except ProvisioningError as error:
        print(f"Ошибка provisioning: {error}", file=sys.stderr)
        sys.exit(1)
