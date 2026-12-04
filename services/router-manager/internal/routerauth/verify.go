package routerauth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strconv"
	"time"
)

// Причины отказа. Наружу не уходят (ответ — UNAUTHENTICATED без подробностей), пишутся в журнал.
var (
	ErrMissing   = errors.New("нет метаданных подписи роутера")
	ErrFormat    = errors.New("неверный формат метаданных подписи")
	ErrKeyID     = errors.New("неизвестный идентификатор мастер-ключа")
	ErrTimestamp = errors.New("время запроса вне окна")
	ErrSignature = errors.New("подпись не сходится")
)

// Verify проверяет подпись в порядке data-model.md: метаданные → ключ по key-id → окно времени → подпись.
// Возвращает одну из Err-причин; совпадение подписи сравнивается через hmac.Equal.
func (k Keyring) Verify(c Call, m Meta, now time.Time) error {
	if m.RouterID == "" || m.TS == "" || m.Nonce == "" || m.KeyID == "" || m.Sig == "" {
		return ErrMissing
	}
	if !validRouterID(m.RouterID) || !validTS(m.TS) || !validNonce(m.Nonce) {
		return ErrFormat
	}
	// Подпись — только каноничная запись base64url: иначе одна и та же подпись имеет несколько строк, а ключ
	// одноразовости (ReplayGuard) строится из строки (FR-018).
	sc := getScratch()
	defer putScratch(sc)
	var got [sha256.Size]byte
	if base64.RawURLEncoding.DecodedLen(len(m.Sig)) != sha256.Size {
		return ErrFormat
	}
	sc.enc = append(sc.enc[:0], m.Sig...)
	if n, err := base64.RawURLEncoding.Decode(got[:], sc.enc); err != nil || n != sha256.Size {
		return ErrFormat
	}
	if sc.enc = base64.RawURLEncoding.AppendEncode(sc.enc[:0], got[:]); string(sc.enc) != m.Sig {
		return ErrFormat
	}
	if c.RouterID != m.RouterID {
		return ErrSignature
	}
	master, ok := k.keys[m.KeyID]
	if !ok {
		return ErrKeyID
	}
	n, err := strconv.ParseInt(m.TS, 10, 64)
	if err != nil {
		return ErrFormat
	}
	d := now.Sub(time.Unix(n, 0))
	if d < 0 {
		d = -d
	}
	if d > k.maxSkew {
		return ErrTimestamp
	}
	sc.signing = appendSigning(sc.signing, c, m.TS, m.Nonce)
	want := macOf(master, m.RouterID, sc.signing)
	if !hmac.Equal(got[:], want) {
		return ErrSignature
	}
	return nil
}

// validTS: десятичное неотрицательное число без ведущих нулей и знаков.
func validTS(s string) bool {
	if s == "" || (len(s) > 1 && s[0] == '0') {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// validNonce: base64url без паддинга, ровно NonceSize байт, каноничная запись.
func validNonce(s string) bool {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(raw) != NonceSize {
		return false
	}
	return base64.RawURLEncoding.EncodeToString(raw) == s
}
