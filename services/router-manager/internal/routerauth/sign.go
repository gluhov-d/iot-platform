// Package routerauth — подпись запросов роутера (ADR-0023, data-model.md «Метаданные запроса роутера»).
// Пакет общий для сервиса и эмулятора: без gRPC и без хранилищ, только стандартная библиотека.
package routerauth

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"
)

// SigVersion — первая строка строки подписи; смена формата меняет версию.
const SigVersion = "v1"

// Имена метаданных запроса (нижний регистр, как в gRPC).
const (
	HeaderRouterID = "x-router-id"
	HeaderTS       = "x-router-ts"
	HeaderNonce    = "x-router-nonce"
	HeaderKeyID    = "x-router-key-id"
	HeaderSig      = "x-router-sig"
)

// NonceSize — длина nonce в байтах до base64url.
const NonceSize = 16

// Keyring — мастер-ключи по идентификатору (ротация — два ключа), текущий для подписи и окно времени.
type Keyring struct {
	current string
	keys    map[string][]byte
	maxSkew time.Duration
}

// Body — поля тела, которые покрывает подпись. Для PollCommand все пустые; Outcome — имя значения enum.
type Body struct {
	CommandID string
	Outcome   string
	Message   string
}

// Call — что подписывается: полное имя метода, роутер и поля тела.
type Call struct {
	FullMethod string
	RouterID   string
	Body       Body
}

// Meta — метаданные запроса роутера (значения заголовков x-router-*).
type Meta struct {
	RouterID string
	TS       string
	Nonce    string
	KeyID    string
	Sig      string
}

// NewKeyring создаёт набор ключей; currentID должен быть среди ключей, maxSkew — окно ±maxSkew.
func NewKeyring(keys map[string][]byte, currentID string, maxSkew time.Duration) (Keyring, error) {
	if len(keys) == 0 {
		return Keyring{}, errors.New("routerauth: нет мастер-ключей")
	}
	if maxSkew <= 0 {
		return Keyring{}, errors.New("routerauth: окно времени должно быть положительным")
	}
	copied := make(map[string][]byte, len(keys))
	for id, key := range keys {
		if len(key) == 0 {
			return Keyring{}, fmt.Errorf("routerauth: мастер-ключ %q пуст", id)
		}
		copied[id] = append([]byte(nil), key...)
	}
	if _, ok := copied[currentID]; !ok {
		return Keyring{}, errors.New("routerauth: текущий мастер-ключ не найден")
	}
	return Keyring{current: currentID, keys: copied, maxSkew: maxSkew}, nil
}

// DeriveRouterKey — K_r = HMAC-SHA256(K_master, router_id).
func DeriveRouterKey(master []byte, routerID string) []byte {
	m := hmac.New(sha256.New, master)
	m.Write([]byte(routerID))
	return m.Sum(nil)
}

// SigningString — строка подписи: v1, полное имя метода, router_id, ts, nonce, command_id, outcome,
// hex(SHA-256(message)); поля через \n, без завершающего перевода строки.
func SigningString(c Call, ts, nonce string) string {
	return string(appendSigning(nil, c, ts, nonce))
}

// appendSigning дописывает строку подписи в dst без промежуточных строк и срезов (горячий путь, FR-027).
func appendSigning(dst []byte, c Call, ts, nonce string) []byte {
	msum := sha256.Sum256([]byte(c.Body.Message))
	dst = append(dst, SigVersion...)
	for _, f := range [...]string{c.FullMethod, c.RouterID, ts, nonce, c.Body.CommandID, c.Body.Outcome} {
		dst = append(dst, '\n')
		dst = append(dst, f...)
	}
	dst = append(dst, '\n')
	return hex.AppendEncode(dst, msum[:])
}

// scratch — буферы одного вызова Sign/Verify. Пул снимает с горячего пути выделения под строку подписи и base64
// (замер до и после — docs/load/router-manager-load.md).
type scratch struct {
	signing []byte
	enc     []byte
}

var scratchPool = sync.Pool{New: func() any { return &scratch{signing: make([]byte, 0, 512), enc: make([]byte, 0, 64)} }}

func getScratch() *scratch { return scratchPool.Get().(*scratch) }

func putScratch(s *scratch) {
	s.signing, s.enc = s.signing[:0], s.enc[:0]
	scratchPool.Put(s)
}

// Sign подписывает запрос текущим мастер-ключом; nonce новый на каждый вызов.
func (k Keyring) Sign(c Call, now time.Time) (Meta, error) {
	if !validRouterID(c.RouterID) {
		return Meta{}, errors.New("routerauth: неверный идентификатор роутера")
	}
	raw := make([]byte, NonceSize)
	if _, err := rand.Read(raw); err != nil {
		return Meta{}, fmt.Errorf("routerauth: nonce: %w", err)
	}
	nonce := base64.RawURLEncoding.EncodeToString(raw)
	ts := strconv.FormatInt(now.Unix(), 10)
	sc := getScratch()
	defer putScratch(sc)
	sc.signing = appendSigning(sc.signing, c, ts, nonce)
	mac := macOf(k.keys[k.current], c.RouterID, sc.signing)
	return Meta{
		RouterID: c.RouterID,
		TS:       ts,
		Nonce:    nonce,
		KeyID:    k.current,
		Sig:      base64.RawURLEncoding.EncodeToString(mac),
	}, nil
}

// macOf — HMAC-SHA256(K_r, строка подписи) с K_r, выведенным из мастер-ключа и роутера.
func macOf(master []byte, routerID string, signing []byte) []byte {
	m := hmac.New(sha256.New, DeriveRouterKey(master, routerID))
	m.Write(signing)
	return m.Sum(nil)
}

// validRouterID: ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$ (data-model.md).
func validRouterID(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		alnum := ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9'
		if i == 0 {
			if !alnum {
				return false
			}
			continue
		}
		if !alnum && ch != '.' && ch != '_' && ch != '-' {
			return false
		}
	}
	return true
}
