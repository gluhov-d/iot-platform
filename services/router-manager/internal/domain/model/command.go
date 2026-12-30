// Package model — типы и правила команд роутеров: статусы, переходы, проверка входных данных.
// Типы собственные: домен не импортирует сгенерированный gRPC-код (internal/archtest).
package model

import (
	"regexp"
	"time"
	"unicode/utf8"
)

// CommandType — тип команды (значения столбца command_type).
type CommandType string

const (
	TypeReboot      CommandType = "REBOOT"
	TypeUpdateAgent CommandType = "UPDATE_AGENT"
)

// Status — статус команды.
type Status string

const (
	StatusNew     Status = "NEW"
	StatusSent    Status = "SENT"
	StatusSuccess Status = "SUCCESS"
	StatusFailed    Status = "FAILED"
	StatusCancelled Status = "CANCELLED"
)

// Final сообщает, что статус итоговый и больше не меняется.
func (s Status) Final() bool {
	return s == StatusSuccess || s == StatusFailed || s == StatusCancelled
}

// FailureReason — причина FAILED.
type FailureReason string

const (
	FailureRouterFailed FailureReason = "ROUTER_FAILED"
	FailureTimeout      FailureReason = "TIMEOUT"
)

// Outcome — итог, который роутер сообщает в ReportResult. Пустое значение — UNSPECIFIED.
type Outcome string

const (
	OutcomeSuccess Outcome = "SUCCESS"
	OutcomeFailed  Outcome = "FAILED"
)

// Valid — итог задан (SUCCESS или FAILED).
func (o Outcome) Valid() bool {
	return o == OutcomeSuccess || o == OutcomeFailed
}

// Границы из data-model.md «Проверка входных данных» — протокольные константы, не настройки.
const (
	MaxMessageRunes = 1024
	MaxRequestIDLen = 128
)

var (
	routerIDRe  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	requestIDRe = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	versionRe   = regexp.MustCompile(`^[0-9A-Za-z.+-]{1,32}$`)
	commandIDRe = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
)

// Command — команда роутеру.
type Command struct {
	ID            string
	RouterID      string
	Type          CommandType
	Params        map[string]string
	RequestID     string
	Status        Status
	FailureReason FailureReason
	ResultMessage string
	CreatedBy     string
	CreatedAt     time.Time
	SentAt        time.Time
	FinishedAt    time.Time
}

// NewCommand — входные данные создания команды (CreateCommand).
type NewCommand struct {
	RouterID  string
	Type      CommandType
	Params    map[string]string
	RequestID string
	CreatedBy string
}

// Validate проверяет поля создания по data-model.md; первая нарушенная проверка — в ошибке.
func (n NewCommand) Validate() error {
	if err := ValidateRouterID(n.RouterID); err != nil {
		return err
	}
	switch n.Type {
	case TypeReboot:
		if len(n.Params) != 0 {
			return invalid("params", "для REBOOT параметры не допускаются")
		}
	case TypeUpdateAgent:
		v, ok := n.Params["version"]
		if !ok || v == "" {
			return invalid("params", "для UPDATE_AGENT нужен непустой version")
		}
		if len(n.Params) != 1 {
			return invalid("params", "для UPDATE_AGENT допустим только version")
		}
		if !versionRe.MatchString(v) {
			return invalid("params", "version: 1–32 символа из [0-9A-Za-z.+-]")
		}
	default:
		return invalid("type", "допустимы REBOOT или UPDATE_AGENT")
	}
	if !requestIDRe.MatchString(n.RequestID) {
		return invalid("request_id", "обязателен, 1–128 символов из [A-Za-z0-9._:-]")
	}
	return nil
}

// Pending строит новую команду со статусом NEW (идентификатор задаёт сервис).
func (n NewCommand) Pending(id string) Command {
	return Command{
		ID:        id,
		RouterID:  n.RouterID,
		Type:      n.Type,
		Params:    n.Params,
		RequestID: n.RequestID,
		Status:    StatusNew,
		CreatedBy: n.CreatedBy,
	}
}

// ValidateRequestID — ключ идемпотентности по шаблону data-model.md.
func ValidateRequestID(id string) error {
	if !requestIDRe.MatchString(id) {
		return invalid("request_id", "обязателен, 1–128 символов из [A-Za-z0-9._:-]")
	}
	return nil
}

// ValidateRouterID — идентификатор роутера по шаблону data-model.md.
func ValidateRouterID(id string) error {
	if !routerIDRe.MatchString(id) {
		return invalid("router_id", "1–64 символа [A-Za-z0-9._-], первый — буква или цифра")
	}
	return nil
}

// ValidateCommandID — command_id должен быть UUID.
func ValidateCommandID(id string) error {
	if !commandIDRe.MatchString(id) {
		return invalid("command_id", "нужен UUID")
	}
	return nil
}

// ValidateMessage — текст роутера до 1024 символов UTF-8 (символов, не байт).
func ValidateMessage(msg string) error {
	if !utf8.ValidString(msg) {
		return invalid("message", "допустим только UTF-8")
	}
	if utf8.RuneCountInString(msg) > MaxMessageRunes {
		return invalid("message", "не больше 1024 символов")
	}
	return nil
}

// Issue переводит NEW в SENT (выдача роутеру). Иначе команда не меняется и applied = false.
func (c Command) Issue(at time.Time) (Command, bool) {
	if c.Status != StatusNew {
		return c, false
	}
	c.Status = StatusSent
	c.SentAt = at
	return c, true
}

// Report применяет ответ роутера по таблице data-model.md «Переходы статусов».
// NEW → ErrCommandNotIssued; SENT → SUCCESS или FAILED(ROUTER_FAILED), applied = true;
// итоговые статусы не меняются, applied = false (поздний ответ на TIMEOUT — тоже).
func (c Command) Report(out Outcome, msg string, at time.Time) (Command, bool, error) {
	if !out.Valid() {
		return c, false, invalid("outcome", "UNSPECIFIED недопустим: SUCCESS или FAILED")
	}
	switch c.Status {
	case StatusNew:
		return c, false, ErrCommandNotIssued
	case StatusSent:
		c.ResultMessage = msg
		c.FinishedAt = at
		if out == OutcomeSuccess {
			c.Status = StatusSuccess
		} else {
			c.Status = StatusFailed
			c.FailureReason = FailureRouterFailed
		}
		return c, true, nil
	default:
		return c, false, nil
	}
}

// Expire переводит SENT в FAILED(TIMEOUT) — проход зависших. Иначе команда не меняется.
func (c Command) Expire(at time.Time) (Command, bool) {
	if c.Status != StatusSent {
		return c, false
	}
	c.Status = StatusFailed
	c.FailureReason = FailureTimeout
	c.FinishedAt = at
	return c, true
}

// StuckCommand — команда, переведённая проходом зависших (для счётчика).
type StuckCommand struct {
	CommandID string
	RouterID  string
	Type      CommandType
	SentAt    time.Time
}

// EventType — тип события outbox (столбец event_type).
type EventType string

// EventCommandStuck — зависшая команда; источник строки лога command_stuck.
const EventCommandStuck EventType = "COMMAND_STUCK"

// Event — строка router_command_events, которую публикация пишет в лог.
type Event struct {
	ID          string
	CommandID   string
	Type        EventType
	RouterID    string
	CommandType CommandType
	SentAt      time.Time
}
