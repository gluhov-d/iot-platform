package emulator

import (
	"errors"
	"time"
)

// Способ получения команд роутером (EMULATOR_MODE, FR-027, ADR-0028).
const (
	// ModePoll — опрос PollCommand раз в PollInterval.
	ModePoll = "poll"
	// ModeWatch — серверный поток WatchCommands; поток отклонён или оборван — роутер возвращается к опросу и снова пробует поток.
	ModeWatch = "watch"
)

// Settings — параметры флота (FR-020). Значения приходят из окружения программы cmd/router-emulator.
type Settings struct {
	// Mode — ModePoll или ModeWatch; пустое значение — ModePoll (так собраны тесты и вызовы без режима).
	Mode string
	// Routers — число роутеров флота; имена — Prefix + номер с 1.
	Routers int
	// Prefix — префикс идентификаторов роутеров (EMULATOR_ROUTER_PREFIX).
	Prefix string
	// PollInterval — пауза между опросами, если команд в ответе нет и more_pending не выставлен.
	PollInterval time.Duration
	// StartJitter — верхняя граница случайного сдвига старта каждого роутера: флот не бьёт пачкой.
	StartJitter time.Duration
	// CallTimeout — срок одного вызова PollCommand или ReportResult (EMULATOR_CALL_TIMEOUT): сервер молчит — вызов прерывается,
	// роутер опрашивает снова (Constitution IV: у каждого исходящего вызова есть тайм-аут).
	CallTimeout time.Duration
	// WatchTimeout — срок одного потока WatchCommands (EMULATOR_WATCH_STREAM_TIMEOUT), только в режиме watch: штатно поток
	// закрывает сервер по ROUTER_WATCH_MAX_DURATION, срок эмулятора больше него и нужен, когда сервер молчит и поток не
	// закрывает (Constitution IV: у каждого исходящего вызова есть тайм-аут). Поток прерван по сроку — роутер опрашивает
	// и снова пробует поток.
	WatchTimeout time.Duration
	// ExecDelay — задержка исполнения команды перед ответом (EMULATOR_EXEC_DELAY).
	ExecDelay time.Duration
	// FailureRate — доля команд, на которые роутер отвечает FAILED; считается по всем командам.
	FailureRate float64
	// SilentRate — доля команд, на которые роутер молчит (команду получает, ответ не шлёт); по всем командам.
	SilentRate float64
	// Seed — зерно генератора решений; у каждого роутера свой поток: Seed + номер роутера.
	Seed int64
}

// validate проверяет параметры до запуска флота.
func (s Settings) validate() error {
	switch {
	case s.Routers <= 0:
		return errors.New("emulator: число роутеров должно быть больше нуля")
	case s.Mode != "" && s.Mode != ModePoll && s.Mode != ModeWatch:
		return errors.New("emulator: режим должен быть poll или watch")
	case s.Prefix == "":
		return errors.New("emulator: префикс идентификаторов роутеров пуст")
	case s.PollInterval <= 0:
		return errors.New("emulator: интервал опроса должен быть положительным")
	case s.CallTimeout <= 0:
		return errors.New("emulator: срок вызова должен быть положительным")
	case s.Mode == ModeWatch && s.WatchTimeout <= 0:
		return errors.New("emulator: срок потока должен быть положительным в режиме watch")
	case s.StartJitter < 0:
		return errors.New("emulator: сдвиг старта не может быть отрицательным")
	case s.ExecDelay < 0:
		return errors.New("emulator: задержка исполнения не может быть отрицательной")
	case !inUnit(s.FailureRate):
		return errors.New("emulator: доля отказов вне [0, 1]")
	case !inUnit(s.SilentRate):
		return errors.New("emulator: доля молчания вне [0, 1]")
	case s.FailureRate+s.SilentRate > 1:
		return errors.New("emulator: доля отказов и доля молчания вместе больше 1")
	}
	return nil
}

// inUnit — число в [0, 1]; NaN не проходит.
func inUnit(x float64) bool {
	return x >= 0 && x <= 1
}
