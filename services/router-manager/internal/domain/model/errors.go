package model

import "errors"

// Ошибки домена. Адаптер in/grpc переводит их в коды gRPC (plan.md, «Ошибки»); причины
// COMMAND_NOT_CREATED и RESULT_UNKNOWN уходят в google.rpc.ErrorInfo.
var (
	// ErrInvalidArgument — неверные поля вызова; конкретное поле и правило — в *InvalidFieldError.
	ErrInvalidArgument = errors.New("неверный аргумент")
	// ErrNotFound — команды нет либо она принадлежит другому роутеру (не раскрываем чужую).
	ErrNotFound = errors.New("команда не найдена")
	// ErrCommandNotIssued — ответ на команду в статусе NEW: роутер её не получал (FAILED_PRECONDITION).
	ErrCommandNotIssued = errors.New("команда не выдана")
	// ErrAlreadyIssued — отмена невозможна, поскольку команда уже выдавалась.
	ErrAlreadyIssued = errors.New("команда уже выдавалась")
	// ErrStorageUnavailable — хранилище недоступно (UNAVAILABLE).
	ErrStorageUnavailable = errors.New("хранилище недоступно")
	// ErrCommandNotCreated — запись точно не выполнена; повтор создания безопасен (COMMAND_NOT_CREATED).
	ErrCommandNotCreated = errors.New("команда не создана")
	// ErrResultUnknown — результат записи неизвестен; повтор с тем же request_id (RESULT_UNKNOWN).
	ErrResultUnknown = errors.New("результат записи неизвестен")
)

// InvalidFieldError — неверное поле запроса с правилом, которое оно нарушило.
type InvalidFieldError struct {
	Field string
	Rule  string
}

func (e *InvalidFieldError) Error() string {
	return "неверное поле " + e.Field + ": " + e.Rule
}

// Is связывает ошибку с ErrInvalidArgument для errors.Is.
func (e *InvalidFieldError) Is(target error) bool {
	return target == ErrInvalidArgument
}

func invalid(field, rule string) error {
	return &InvalidFieldError{Field: field, Rule: rule}
}
