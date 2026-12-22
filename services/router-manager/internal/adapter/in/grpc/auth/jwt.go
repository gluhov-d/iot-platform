// Package auth — проверка вызывающих gRPC: сервисный токен Keycloak для RouterAdminService (jwt.go) и подпись
// роутера для RouterAgentService (router.go, replay_guard.go). Причины отказа — в журнал, клиенту — код без подробностей.
package auth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/MicahParks/keyfunc/v3"
	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Префиксы полных имён методов gRPC (info.FullMethod).
const (
	RouterAdminPrefix = "/iotplatform.router.v1.RouterAdminService/"
	RouterAgentPrefix = "/iotplatform.router.v1.RouterAgentService/"
)

// Роли клиента аудитории в resource_access.<аудитория>.roles.
const (
	RoleCommandsWrite = "commands.write"
	RoleCommandsRead  = "commands.read"
)

type clientIDKey struct{}

// WithClientID кладёт client_id проверенного сервисного токена в контекст обработчика.
func WithClientID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, clientIDKey{}, id)
}

// ClientIDFromContext возвращает client_id сервисного токена, проверенного перехватчиком (created_by команды).
func ClientIDFromContext(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(clientIDKey{}).(string)
	return id, ok && id != ""
}

// requiredRoles — роль на каждый метод администратора; метод вне таблицы отклоняется.
var requiredRoles = map[string]string{
	RouterAdminPrefix + "CreateCommand":          RoleCommandsWrite,
	RouterAdminPrefix + "GetCommand":             RoleCommandsRead,
	RouterAdminPrefix + "FindCommandByRequestId": RoleCommandsRead,
	RouterAdminPrefix + "CancelCommand":          RoleCommandsWrite,
}

// Config — параметры проверки токена (переменные KEYCLOAK_*, JWT_CLOCK_SKEW, ROUTER_MANAGER_AUDIENCE).
type Config struct {
	Issuer          string
	JWKSURL         string
	Audience        string
	ClockSkew       time.Duration
	JWKSReadTimeout time.Duration
	// JWKSRefreshInterval — период обновления ключей (KEYCLOAK_JWK_REFRESH_INTERVAL); обязателен, значения по умолчанию нет.
	JWKSRefreshInterval time.Duration
}

// Verifier проверяет сервисный токен: RS256 по ключам realm, iss, exp (с ClockSkew), aud, client_id есть, sid нет,
// роль в resource_access[аудитория].roles. Ключи JWKS кэшируются; неизвестный kid обновляет их не чаще раза в минуту.
type Verifier struct {
	audience string
	kf       keyfunc.Keyfunc
	parser   *jwt.Parser
	logger   *slog.Logger
}

// NewVerifier загружает JWKS строго: недоступный адрес, ошибка ответа или пустой набор ключей — ошибка конструктора
// (сервис не стартует, а не молча отвергает все токены).
func NewVerifier(ctx context.Context, cfg Config, logger *slog.Logger) (*Verifier, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.JWKSRefreshInterval <= 0 {
		return nil, errors.New("auth: интервал обновления JWKS должен быть положительным (KEYCLOAK_JWK_REFRESH_INTERVAL)")
	}
	kf, err := keyfunc.NewDefaultOverrideCtx(ctx, []string{cfg.JWKSURL}, keyfunc.Override{
		HTTPTimeout:               cfg.JWKSReadTimeout,
		RefreshInterval:           cfg.JWKSRefreshInterval,
		RefreshUnknownKID:         rate.NewLimiter(rate.Every(time.Minute), 1),
		RateLimitWaitMax:          0,
		NoErrorReturnFirstHTTPReq: boolPtr(false),
		RefreshErrorHandlerFunc: func(string) func(context.Context, error) {
			return func(_ context.Context, err error) {
				logger.Error("обновление JWKS не удалось, действуют прежние ключи", "reason", err.Error())
			}
		},
	})
	if err != nil {
		return nil, fmt.Errorf("auth: загрузка JWKS: %w", err)
	}
	keys, err := kf.Storage().KeyReadAll(ctx)
	if err != nil {
		return nil, fmt.Errorf("auth: чтение ключей JWKS: %w", err)
	}
	if len(keys) == 0 {
		return nil, errors.New("auth: JWKS не содержит ключей")
	}
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{jwt.SigningMethodRS256.Alg()}),
		jwt.WithIssuer(cfg.Issuer),
		jwt.WithAudience(cfg.Audience),
		jwt.WithExpirationRequired(),
		jwt.WithLeeway(cfg.ClockSkew),
	)
	return &Verifier{audience: cfg.Audience, kf: kf, parser: parser, logger: logger}, nil
}

// UnaryInterceptor проверяет токен на вызовах RouterAdminService; остальные методы пропускает без изменений.
func (v *Verifier) UnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !strings.HasPrefix(info.FullMethod, RouterAdminPrefix) {
			return handler(ctx, req)
		}
		role, ok := requiredRoles[info.FullMethod]
		if !ok {
			v.logger.WarnContext(ctx, "метод администратора без роли", "method", info.FullMethod)
			return nil, status.Error(codes.PermissionDenied, "permission denied")
		}
		token, ok := bearerToken(ctx)
		if !ok {
			v.logger.WarnContext(ctx, "нет сервисного токена", "method", info.FullMethod)
			return nil, status.Error(codes.Unauthenticated, "unauthenticated")
		}
		clientID, err := v.check(ctx, token, role, info.FullMethod)
		if err != nil {
			return nil, err
		}
		return handler(WithClientID(ctx, clientID), req)
	}
}

// check возвращает client_id при успехе, Unauthenticated при ошибке токена и PermissionDenied при ошибке прав.
func (v *Verifier) check(ctx context.Context, token, role, method string) (string, error) {
	claims := jwt.MapClaims{}
	if _, err := v.parser.ParseWithClaims(token, claims, v.kf.Keyfunc); err != nil {
		v.logger.WarnContext(ctx, "сервисный токен отклонён", "method", method, "reason", err.Error())
		return "", status.Error(codes.Unauthenticated, "unauthenticated")
	}
	// Как ServiceAccountValidator device-service: есть client_id, нет sid (пользовательский токен).
	clientID, _ := claims["client_id"].(string)
	const internal = "api-orchestrator-internal"
	azp, _ := claims["azp"].(string)
	if clientID == internal || azp == internal {
		aud, err := claims.GetAudience()
		if err != nil || len(aud) != 1 || aud[0] != v.audience || clientID != internal || azp != internal {
			return "", status.Error(codes.Unauthenticated, "unauthenticated")
		}
	}
	if clientID == "" {
		v.logger.WarnContext(ctx, "токен без client_id", "method", method)
		return "", status.Error(codes.PermissionDenied, "permission denied")
	}
	if _, hasSID := claims["sid"]; hasSID {
		v.logger.WarnContext(ctx, "пользовательский токен, нужен сервисный", "method", method)
		return "", status.Error(codes.PermissionDenied, "permission denied")
	}
	if !hasRole(claims, v.audience, role) {
		v.logger.WarnContext(ctx, "нет роли в токене", "method", method, "role", role)
		return "", status.Error(codes.PermissionDenied, "permission denied")
	}
	return clientID, nil
}

// hasRole читает resource_access[client].roles.
func hasRole(claims jwt.MapClaims, client, role string) bool {
	access, ok := claims["resource_access"].(map[string]any)
	if !ok {
		return false
	}
	entry, ok := access[client].(map[string]any)
	if !ok {
		return false
	}
	roles, ok := entry["roles"].([]any)
	if !ok {
		return false
	}
	for _, r := range roles {
		if s, ok := r.(string); ok && s == role {
			return true
		}
	}
	return false
}

// bearerToken достаёт токен из заголовка authorization: Bearer <токен>.
func bearerToken(ctx context.Context) (string, bool) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", false
	}
	vals := md.Get("authorization")
	if len(vals) == 0 {
		return "", false
	}
	const prefix = "Bearer "
	if !strings.HasPrefix(vals[0], prefix) {
		return "", false
	}
	token := strings.TrimPrefix(vals[0], prefix)
	return token, token != ""
}

func boolPtr(b bool) *bool { return &b }
