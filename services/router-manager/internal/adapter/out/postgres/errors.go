package postgres

import (
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/port"
)

// classifyWrite относит ошибку вставки команды (research.md R24):
//   - pgconn.SafeToRetry — ошибка до отправки данных серверу: запись точно не выполнена;
//   - *pgconn.ConnectError — провал подключения: запрос не отправлен, точно не выполнена (у ConnectError в pgx v5.13.0
//     нет SafeToRetry, поэтому проверяется отдельно);
//   - *pgconn.PgError — сервер отклонил выражение и откатил его: тоже точно не выполнена;
//   - остальное (срок контекста, обрыв после отправки) — результат неизвестен, ошибка проходит как есть.
//
// Возвращаемая ошибка сохраняет исходную причину для лога (%w).
func classifyWrite(err error) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	var connErr *pgconn.ConnectError
	if pgconn.SafeToRetry(err) || errors.As(err, &connErr) || errors.As(err, &pgErr) {
		return fmt.Errorf("%w: %w", port.ErrNotApplied, err)
	}
	return err
}
