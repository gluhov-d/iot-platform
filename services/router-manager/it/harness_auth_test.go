//go:build integration

package it

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

// Токены — у настоящего Keycloak (R15, R16): client_credentials для сервисных клиентов realm; пользовательский токен
// создаётся через Admin API (в realm из репозитория пользователей нет; realm-файл не меняется).

const (
	itUserClient = "router-manager-it-user"
	itUserName   = "it-user"
)

var httpClient = &http.Client{Timeout: 20 * time.Second}

// userTok — пользовательский токен теста (создаётся один раз на пакет).
var (
	userOnce  sync.Once
	userTokV  string
	userErrV  error
	userSetup sync.Mutex
)

// clientToken — токен сервисной учётной записи клиента realm (client_credentials) с секретом из стенда теста.
func clientToken(t *testing.T, clientID string) string {
	t.Helper()
	secret, ok := stk.secrets[clientID]
	if !ok {
		t.Fatalf("нет секрета клиента %s", clientID)
	}
	return tokenRequest(t, realmURL("/protocol/openid-connect/token"), url.Values{
		"grant_type":    {"client_credentials"},
		"client_id":     {clientID},
		"client_secret": {secret},
	})
}

// userToken — пользовательский токен (password grant) публичного клиента с аудиторией router-manager, без ролей.
func userToken(t *testing.T) string {
	t.Helper()
	userOnce.Do(func() {
		userTokV, userErrV = setupUserToken()
	})
	if userErrV != nil {
		t.Fatalf("пользовательский токен: %v", userErrV)
	}
	return userTokV
}

// setupUserToken создаёт клиента и пользователя через Admin API мастер-realm и запрашивает токен.
func setupUserToken() (string, error) {
	password := randToken(16)
	if err := enableMasterHTTP(); err != nil {
		return "", err
	}
	admin, err := masterAdminToken()
	if err != nil {
		return "", err
	}
	client := map[string]any{
		"clientId":                  itUserClient,
		"enabled":                   true,
		"publicClient":              true,
		"directAccessGrantsEnabled": true,
		"serviceAccountsEnabled":    false,
		"protocolMappers": []map[string]any{{
			"name":            "router-manager-audience",
			"protocol":        "openid-connect",
			"protocolMapper":  "oidc-audience-mapper",
			"consentRequired": false,
			"config": map[string]string{
				"included.client.audience": "router-manager",
				"id.token.claim":           "false",
				"access.token.claim":       "true",
			},
		}},
	}
	if err := adminPost(admin, "/clients", client); err != nil {
		return "", err
	}
	user := map[string]any{
		"username":      itUserName,
		"enabled":       true,
		"emailVerified": true,
		"email":         itUserName + "@it.example",
		"firstName":     "Integration",
		"lastName":      "Test",
		"credentials": []map[string]any{{
			"type": "password", "value": password, "temporary": false,
		}},
	}
	if err := adminPost(admin, "/users", user); err != nil {
		return "", err
	}
	body, err := postForm(realmURL("/protocol/openid-connect/token"), url.Values{
		"grant_type": {"password"},
		"client_id":  {itUserClient},
		"username":   {itUserName},
		"password":   {password},
	})
	if err != nil {
		return "", err
	}
	return body, nil
}

// enableMasterHTTP разрешает админ-вход мастер-realm по HTTP из теста (sslRequired=NONE), как в device-service:
// kcadm выполняется внутри контейнера по localhost, режим мастер-realm правится только здесь.
func enableMasterHTTP() error {
	userSetup.Lock()
	defer userSetup.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	for _, cmd := range [][]string{
		{"/opt/keycloak/bin/kcadm.sh", "config", "credentials", "--server", "http://localhost:8080",
			"--realm", "master", "--user", stk.kcAdminUser, "--password", stk.kcAdminPass},
		{"/opt/keycloak/bin/kcadm.sh", "update", "realms/master", "-s", "sslRequired=NONE"},
	} {
		code, out, err := stk.kcCtr.Exec(ctx, cmd)
		if err != nil {
			return fmt.Errorf("kcadm: %w", err)
		}
		if code != 0 {
			msg, _ := io.ReadAll(out)
			return fmt.Errorf("kcadm %s: код %d: %s", cmd[1], code, strings.TrimSpace(string(msg)))
		}
	}
	return nil
}

// masterAdminToken — токен администратора мастер-realm (admin-cli, password grant).
func masterAdminToken() (string, error) {
	return postForm(stk.kcBase+"/realms/master/protocol/openid-connect/token", url.Values{
		"grant_type": {"password"},
		"client_id":  {"admin-cli"},
		"username":   {stk.kcAdminUser},
		"password":   {stk.kcAdminPass},
	})
}

// adminPost — POST в Admin API realm iot-platform с JSON-телом.
func adminPost(token, path string, body any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		stk.kcBase+"/admin/realms/"+realmName+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("Admin API %s: HTTP %d", path, resp.StatusCode)
	}
	return nil
}

// tokenRequest — запрос токена на endpoint; при отказе — тест падает (без вывода секретов).
func tokenRequest(t *testing.T, endpoint string, form url.Values) string {
	t.Helper()
	tok, err := postForm(endpoint, form)
	if err != nil {
		t.Fatalf("токен: %v", err)
	}
	return tok
}

// postForm — POST form на token endpoint; возвращает access_token.
func postForm(endpoint string, form url.Values) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("Keycloak отказал в токене: HTTP %d", resp.StatusCode)
	}
	var out struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", err
	}
	if out.AccessToken == "" {
		return "", fmt.Errorf("в ответе Keycloak нет access_token")
	}
	return out.AccessToken, nil
}

// realmURL — адрес realm iot-platform на адресе Keycloak теста (тот же iss, что у сервиса).
func realmURL(suffix string) string {
	return stk.kcBase + "/realms/" + realmName + suffix
}
