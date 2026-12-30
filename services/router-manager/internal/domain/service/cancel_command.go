package service

import (
	"context"
	"errors"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/domain/model"
)

// Cancel отменяет только NEW; повтор для CANCELLED подтверждает сохранённый результат.
func (s *CommandService) Cancel(ctx context.Context, commandID string) (model.Command, error) {
	if err := model.ValidateCommandID(commandID); err != nil {
		return model.Command{}, err
	}
	cmd, err := s.store.Cancel(ctx, commandID)
	if err != nil {
		if errors.Is(err, model.ErrNotFound) || errors.Is(err, model.ErrAlreadyIssued) {
			return model.Command{}, err
		}
		return model.Command{}, s.storageError(ctx, "отмена команды", err)
	}
	return cmd, nil
}
