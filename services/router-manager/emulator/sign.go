package emulator

import (
	"time"

	"google.golang.org/grpc/metadata"

	"github.com/gluhov-d/iot-platform/services/router-manager/internal/routerauth"
)

// SignMetadata подписывает вызов текущим мастер-ключом и возвращает заголовки x-router-* (ADR-0023).
// Каждый вызов получает новый nonce. Подпись делает только routerauth.Keyring.Sign — строка подписи не дублируется.
func SignMetadata(kr routerauth.Keyring, c routerauth.Call, now time.Time) (metadata.MD, error) {
	m, err := kr.Sign(c, now)
	if err != nil {
		return nil, err
	}
	return metadata.Pairs(
		routerauth.HeaderRouterID, m.RouterID,
		routerauth.HeaderTS, m.TS,
		routerauth.HeaderNonce, m.Nonce,
		routerauth.HeaderKeyID, m.KeyID,
		routerauth.HeaderSig, m.Sig,
	), nil
}
