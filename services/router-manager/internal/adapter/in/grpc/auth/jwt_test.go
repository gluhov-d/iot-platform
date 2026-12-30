package auth

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"

	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	testIssuer   = "http://localhost:8080/realms/iot-platform"
	testAudience = "router-manager"
	testKID      = "kid-test-1"
	testSkew     = 30 * time.Second

	methodCreate = "/iotplatform.router.v1.RouterAdminService/CreateCommand"
	methodGet    = "/iotplatform.router.v1.RouterAdminService/GetCommand"
	methodPoll   = "/iotplatform.router.v1.RouterAgentService/PollCommand"
)

// jwtFixture — настоящий JWKS на httptest со своими RSA-ключами; токены подписываются здесь же.
type jwtFixture struct {
	signing  *rsa.PrivateKey // ключ, опубликованный в JWKS
	foreign  *rsa.PrivateKey // ключ, которого нет в JWKS
	jwksURL  string
	verifier *Verifier
	logs     *bytes.Buffer
}

func newRSAKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("генерация ключа: %v", err)
	}
	return k
}

func jwksJSON(t *testing.T, pub *rsa.PublicKey, kid string) []byte {
	t.Helper()
	doc := map[string]any{"keys": []map[string]string{{
		"kty": "RSA",
		"kid": kid,
		"alg": "RS256",
		"use": "sig",
		"n":   base64.RawURLEncoding.EncodeToString(pub.N.Bytes()),
		"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(pub.E)).Bytes()),
	}}}
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("JWKS: %v", err)
	}
	return raw
}

func newJWTFixture(t *testing.T) *jwtFixture {
	t.Helper()
	signing := newRSAKey(t)
	body := jwksJSON(t, &signing.PublicKey, testKID)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)

	logs := &bytes.Buffer{}
	v, err := NewVerifier(context.Background(), Config{
		Issuer:              testIssuer,
		JWKSURL:             srv.URL + "/certs",
		Audience:            testAudience,
		ClockSkew:           testSkew,
		JWKSReadTimeout:     2 * time.Second,
		JWKSRefreshInterval: time.Hour,
	}, slog.New(slog.NewJSONHandler(logs, nil)))
	if err != nil {
		t.Fatalf("NewVerifier с настоящим JWKS: %v", err)
	}
	return &jwtFixture{signing: signing, foreign: newRSAKey(t), jwksURL: srv.URL, verifier: v, logs: logs}
}

// serviceClaims — claims сервисной учётки: client_id есть, sid нет, роли клиента router-manager.
func serviceClaims(now time.Time, roles ...string) jwt.MapClaims {
	return jwt.MapClaims{
		"iss":       testIssuer,
		"aud":       []string{testAudience},
		"exp":       now.Add(5 * time.Minute).Unix(),
		"iat":       now.Unix(),
		"client_id": "router-manager-consumer",
		"resource_access": map[string]any{
			testAudience: map[string]any{"roles": roles},
		},
	}
}

func signRS256(t *testing.T, key *rsa.PrivateKey, kid string, claims jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tok.Header["kid"] = kid
	s, err := tok.SignedString(key)
	if err != nil {
		t.Fatalf("подпись токена: %v", err)
	}
	return s
}

// callInterceptor вызывает перехватчик напрямую: authz — значение заголовка authorization ("" — заголовка нет).
func callInterceptor(t *testing.T, ic grpc.UnaryServerInterceptor, method, authz string) (called bool, err error) {
	t.Helper()
	ctx := context.Background()
	if authz != "" {
		ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", authz))
	}
	_, err = ic(ctx, struct{}{}, &grpc.UnaryServerInfo{FullMethod: method}, func(context.Context, any) (any, error) {
		called = true
		return nil, nil
	})
	return called, err
}

func TestNewVerifier_StrictStart(t *testing.T) {
	validBody := func(t *testing.T) []byte {
		return jwksJSON(t, &newRSAKey(t).PublicKey, testKID)
	}
	tests := []struct {
		name    string
		handler func(t *testing.T, release <-chan struct{}) http.HandlerFunc
		timeout time.Duration
		wantErr bool
	}{
		{
			name: "JWKS отвечает 500 — сервис не стартует",
			handler: func(*testing.T, <-chan struct{}) http.HandlerFunc {
				return func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) }
			},
			timeout: 2 * time.Second,
			wantErr: true,
		},
		{
			name: "JWKS пустой (нет ключей) — сервис не стартует",
			handler: func(*testing.T, <-chan struct{}) http.HandlerFunc {
				return func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"keys":[]}`)) }
			},
			timeout: 2 * time.Second,
			wantErr: true,
		},
		{
			name: "JWKS не отвечает за срок чтения — сервис не стартует",
			handler: func(t *testing.T, release <-chan struct{}) http.HandlerFunc {
				return func(w http.ResponseWriter, _ *http.Request) {
					<-release
				}
			},
			timeout: 200 * time.Millisecond,
			wantErr: true,
		},
		{
			name: "JWKS с ключом — старт успешен",
			handler: func(t *testing.T, _ <-chan struct{}) http.HandlerFunc {
				body := validBody(t)
				return func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(body) }
			},
			timeout: 2 * time.Second,
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			release := make(chan struct{})
			var once sync.Once
			closeRelease := func() { once.Do(func() { close(release) }) }
			srv := httptest.NewServer(tt.handler(t, release))
			// Порядок очистки: сначала отпустить зависший обработчик, затем закрыть сервер.
			t.Cleanup(srv.Close)
			t.Cleanup(closeRelease)

			start := time.Now()
			_, err := NewVerifier(context.Background(), Config{
				Issuer:              testIssuer,
				JWKSURL:             srv.URL + "/certs",
				Audience:            testAudience,
				ClockSkew:           testSkew,
				JWKSReadTimeout:     tt.timeout,
				JWKSRefreshInterval: time.Hour,
			}, slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)))
			elapsed := time.Since(start)

			if tt.wantErr && err == nil {
				t.Fatal("ожидалась ошибка конструктора (строгий старт)")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("неожиданная ошибка: %v", err)
			}
			if tt.wantErr && elapsed > 3*time.Second {
				t.Errorf("отказ пришёл за %v, срок чтения JWKS %v", elapsed, tt.timeout)
			}
		})
	}
}

// Интервал обновления JWKS приходит из окружения и обязателен: нулевой — ошибка конструктора, а не зашитый час (Constitution IV).
func TestNewVerifier_givenZeroRefreshInterval_whenNew_thenError(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(srv.Close)
	_, err := NewVerifier(context.Background(), Config{
		Issuer:          testIssuer,
		JWKSURL:         srv.URL + "/certs",
		Audience:        testAudience,
		ClockSkew:       testSkew,
		JWKSReadTimeout: time.Second,
	}, slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)))
	if err == nil || !strings.Contains(err.Error(), "интервал обновления JWKS") {
		t.Fatalf("ошибка = %v, ожидалась про интервал обновления JWKS", err)
	}
}

func TestNewVerifier_UnreachableJWKSFailsStart(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL + "/certs"
	srv.Close() // адрес закрыт — подключение отвергается
	_, err := NewVerifier(context.Background(), Config{
		Issuer:              testIssuer,
		JWKSURL:             url,
		Audience:            testAudience,
		ClockSkew:           testSkew,
		JWKSReadTimeout:     time.Second,
		JWKSRefreshInterval: time.Hour,
	}, slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)))
	if err == nil {
		t.Fatal("JWKS недоступен: ожидалась ошибка конструктора")
	}
}

func TestVerifier_ServiceTokenRules(t *testing.T) {
	type tokenCase struct {
		name    string
		method  string
		build   func(t *testing.T, f *jwtFixture) string // значение заголовка authorization
		wantErr codes.Code                               // codes.OK — вызов проходит
	}
	now := time.Now()
	bearerOf := func(tok string) string { return "Bearer " + tok }
	tests := []tokenCase{
		{
			name: "верный токен на CreateCommand с ролью commands.write — проходит", method: methodCreate,
			build: func(t *testing.T, f *jwtFixture) string {
				return bearerOf(signRS256(t, f.signing, testKID, serviceClaims(now, "commands.write")))
			},
			wantErr: codes.OK,
		},
		{
			name: "верный токен на GetCommand с ролью commands.read — проходит", method: methodGet,
			build: func(t *testing.T, f *jwtFixture) string {
				return bearerOf(signRS256(t, f.signing, testKID, serviceClaims(now, "commands.read")))
			},
			wantErr: codes.OK,
		},
		{
			name: "FindCommandByRequestId принимает singleton audience и commands.read", method: RouterAdminPrefix + "FindCommandByRequestId",
			build: func(t *testing.T, f *jwtFixture) string {
				claims := serviceClaims(now, "commands.read")
				claims["azp"] = "api-orchestrator-internal"
				claims["client_id"] = "api-orchestrator-internal"
				claims["aud"] = testAudience
				return bearerOf(signRS256(t, f.signing, testKID, claims))
			},
			wantErr: codes.OK,
		},
		{
			name: "CancelCommand принимает singleton audience и commands.write", method: RouterAdminPrefix + "CancelCommand",
			build: func(t *testing.T, f *jwtFixture) string {
				claims := serviceClaims(now, "commands.write")
				claims["azp"] = "api-orchestrator-internal"
				claims["client_id"] = "api-orchestrator-internal"
				claims["aud"] = testAudience
				return bearerOf(signRS256(t, f.signing, testKID, claims))
			},
			wantErr: codes.OK,
		},
		{
			name: "CancelCommand с одной commands.read — PERMISSION_DENIED", method: RouterAdminPrefix + "CancelCommand",
			build: func(t *testing.T, f *jwtFixture) string {
				claims := serviceClaims(now, "commands.read")
				claims["azp"] = "api-orchestrator-internal"
				claims["client_id"] = "api-orchestrator-internal"
				return bearerOf(signRS256(t, f.signing, testKID, claims))
			},
			wantErr: codes.PermissionDenied,
		},
		{
			name: "FindCommandByRequestId с одной commands.write — PERMISSION_DENIED", method: RouterAdminPrefix + "FindCommandByRequestId",
			build: func(t *testing.T, f *jwtFixture) string {
				claims := serviceClaims(now, "commands.write")
				claims["azp"] = "api-orchestrator-internal"
				claims["client_id"] = "api-orchestrator-internal"
				return bearerOf(signRS256(t, f.signing, testKID, claims))
			},
			wantErr: codes.PermissionDenied,
		},
		{
			name: "служебный токен с двумя получателями", method: methodCreate,
			build: func(t *testing.T, f *jwtFixture) string {
				claims := serviceClaims(now, "commands.write")
				claims["client_id"] = "api-orchestrator-internal"
				claims["azp"] = claims["client_id"]
				claims["aud"] = []string{testAudience, "event-service"}
				return bearerOf(signRS256(t, f.signing, testKID, claims))
			},
			wantErr: codes.Unauthenticated,
		},
		{
			name: "служебный токен с чужим azp", method: methodGet,
			build: func(t *testing.T, f *jwtFixture) string {
				claims := serviceClaims(now, "commands.read")
				claims["client_id"] = "api-orchestrator-internal"
				claims["azp"] = "foreign"
				return bearerOf(signRS256(t, f.signing, testKID, claims))
			},
			wantErr: codes.Unauthenticated,
		},
		{
			name: "нет токена — UNAUTHENTICATED", method: methodCreate,
			build:   func(t *testing.T, f *jwtFixture) string { return "" },
			wantErr: codes.Unauthenticated,
		},
		{
			name: "не Bearer (Basic) — UNAUTHENTICATED", method: methodCreate,
			build: func(t *testing.T, f *jwtFixture) string {
				return "Basic " + signRS256(t, f.signing, testKID, serviceClaims(now, "commands.write"))
			},
			wantErr: codes.Unauthenticated,
		},
		{
			name: "мусор вместо токена — UNAUTHENTICATED", method: methodCreate,
			build:   func(t *testing.T, f *jwtFixture) string { return bearerOf("not.a.jwt") },
			wantErr: codes.Unauthenticated,
		},
		{
			name: "чужая аудитория (device-service) — UNAUTHENTICATED", method: methodCreate,
			build: func(t *testing.T, f *jwtFixture) string {
				c := serviceClaims(now, "commands.write")
				c["aud"] = []string{"device-service"}
				return bearerOf(signRS256(t, f.signing, testKID, c))
			},
			wantErr: codes.Unauthenticated,
		},
		{
			name: "просрочен (exp раньше срока часов) — UNAUTHENTICATED", method: methodCreate,
			build: func(t *testing.T, f *jwtFixture) string {
				c := serviceClaims(now, "commands.write")
				c["exp"] = now.Add(-2 * testSkew).Unix()
				return bearerOf(signRS256(t, f.signing, testKID, c))
			},
			wantErr: codes.Unauthenticated,
		},
		{
			name: "поддельная подпись (чужой ключ при известном kid) — UNAUTHENTICATED", method: methodCreate,
			build: func(t *testing.T, f *jwtFixture) string {
				return bearerOf(signRS256(t, f.foreign, testKID, serviceClaims(now, "commands.write")))
			},
			wantErr: codes.Unauthenticated,
		},
		{
			name: "неизвестный kid — UNAUTHENTICATED", method: methodCreate,
			build: func(t *testing.T, f *jwtFixture) string {
				return bearerOf(signRS256(t, f.signing, "kid-unknown", serviceClaims(now, "commands.write")))
			},
			wantErr: codes.Unauthenticated,
		},
		{
			name: "чужой издатель — UNAUTHENTICATED", method: methodCreate,
			build: func(t *testing.T, f *jwtFixture) string {
				c := serviceClaims(now, "commands.write")
				c["iss"] = "http://evil.example/realms/other"
				return bearerOf(signRS256(t, f.signing, testKID, c))
			},
			wantErr: codes.Unauthenticated,
		},
		{
			name: "подпись HS256 с kid из JWKS (подмена алгоритма) — UNAUTHENTICATED", method: methodCreate,
			build: func(t *testing.T, f *jwtFixture) string {
				tok := jwt.NewWithClaims(jwt.SigningMethodHS256, serviceClaims(now, "commands.write"))
				tok.Header["kid"] = testKID
				s, err := tok.SignedString([]byte("public-key-as-secret"))
				if err != nil {
					t.Fatalf("HS256: %v", err)
				}
				return bearerOf(s)
			},
			wantErr: codes.Unauthenticated,
		},
		{
			name: "нет роли (пустой список ролей) на CreateCommand — PERMISSION_DENIED", method: methodCreate,
			build: func(t *testing.T, f *jwtFixture) string {
				return bearerOf(signRS256(t, f.signing, testKID, serviceClaims(now)))
			},
			wantErr: codes.PermissionDenied,
		},
		{
			name: "роль commands.read на CreateCommand — PERMISSION_DENIED", method: methodCreate,
			build: func(t *testing.T, f *jwtFixture) string {
				return bearerOf(signRS256(t, f.signing, testKID, serviceClaims(now, "commands.read")))
			},
			wantErr: codes.PermissionDenied,
		},
		{
			name: "роль commands.write на GetCommand — PERMISSION_DENIED", method: methodGet,
			build: func(t *testing.T, f *jwtFixture) string {
				return bearerOf(signRS256(t, f.signing, testKID, serviceClaims(now, "commands.write")))
			},
			wantErr: codes.PermissionDenied,
		},
		{
			name: "нет resource_access для аудитории — PERMISSION_DENIED", method: methodCreate,
			build: func(t *testing.T, f *jwtFixture) string {
				c := serviceClaims(now, "commands.write")
				delete(c, "resource_access")
				return bearerOf(signRS256(t, f.signing, testKID, c))
			},
			wantErr: codes.PermissionDenied,
		},
		{
			name: "пользовательский токен (есть sid) — PERMISSION_DENIED", method: methodCreate,
			build: func(t *testing.T, f *jwtFixture) string {
				c := serviceClaims(now, "commands.write")
				c["sid"] = "3f1c2a7e-session"
				return bearerOf(signRS256(t, f.signing, testKID, c))
			},
			wantErr: codes.PermissionDenied,
		},
		{
			name: "токен без client_id — PERMISSION_DENIED", method: methodCreate,
			build: func(t *testing.T, f *jwtFixture) string {
				c := serviceClaims(now, "commands.write")
				delete(c, "client_id")
				return bearerOf(signRS256(t, f.signing, testKID, c))
			},
			wantErr: codes.PermissionDenied,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newJWTFixture(t)
			authz := tt.build(t, f)
			called, err := callInterceptor(t, f.verifier.UnaryInterceptor(), tt.method, authz)
			if got := status.Code(err); got != tt.wantErr {
				t.Fatalf("код = %v, ожидалось %v (ошибка: %v)", got, tt.wantErr, err)
			}
			if tt.wantErr == codes.OK && !called {
				t.Fatal("обработчик не вызван при допустимом токене")
			}
			if tt.wantErr != codes.OK && called {
				t.Fatal("обработчик вызван при отказе")
			}
			if tt.wantErr == codes.Unauthenticated && status.Convert(err).Message() != "unauthenticated" {
				t.Errorf("текст ответа %q, ожидалось unauthenticated", status.Convert(err).Message())
			}
			if tt.wantErr == codes.PermissionDenied && status.Convert(err).Message() != "permission denied" {
				t.Errorf("текст ответа %q, ожидалось permission denied", status.Convert(err).Message())
			}
		})
	}
}

func TestVerifier_InterceptorSkipsRouterAgentMethods(t *testing.T) {
	f := newJWTFixture(t)
	called, err := callInterceptor(t, f.verifier.UnaryInterceptor(), methodPoll, "")
	if err != nil {
		t.Fatalf("метод роутера не должен проверяться сервисным токеном: %v", err)
	}
	if !called {
		t.Fatal("обработчик метода роутера не вызван")
	}
}

// Правка 1: проверенный client_id доходит до обработчика через контекст (created_by, data-model.md).
func TestVerifier_PutsClientIDIntoHandlerContext(t *testing.T) {
	f := newJWTFixture(t)
	authz := "Bearer " + signRS256(t, f.signing, testKID, serviceClaims(time.Now(), "commands.write"))
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", authz))
	var got string
	var ok bool
	_, err := f.verifier.UnaryInterceptor()(ctx, struct{}{}, &grpc.UnaryServerInfo{FullMethod: methodCreate},
		func(c context.Context, _ any) (any, error) {
			got, ok = ClientIDFromContext(c)
			return nil, nil
		})
	if err != nil {
		t.Fatalf("верный токен отклонён: %v", err)
	}
	if !ok || got != "router-manager-consumer" {
		t.Fatalf("client_id в контексте = %q (ok=%v), ожидалось router-manager-consumer", got, ok)
	}
}

func TestVerifier_LogDoesNotContainToken(t *testing.T) {
	f := newJWTFixture(t)
	bad := "Bearer " + signRS256(t, f.foreign, testKID, serviceClaims(time.Now(), "commands.write"))
	if _, err := callInterceptor(t, f.verifier.UnaryInterceptor(), methodCreate, bad); err == nil {
		t.Fatal("ожидался отказ")
	}
	token := strings.TrimPrefix(bad, "Bearer ")
	if strings.Contains(f.logs.String(), token) {
		t.Fatal("токен попал в журнал")
	}
	if f.logs.Len() == 0 {
		t.Fatal("причина отказа не записана в журнал")
	}
}
