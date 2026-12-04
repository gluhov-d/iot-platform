package routerauth

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"
)

const (
	testMethodReport = "/iotplatform.router.v1.RouterAgentService/ReportResult"
	testMethodPoll   = "/iotplatform.router.v1.RouterAgentService/PollCommand"
	testRouterID     = "router-1"
	testCommandID    = "0190a7c4-7d3e-7b2a-9c1f-2e4d6a8b0c12"
)

var t0 = time.Unix(1798000000, 0)

func mustKeyring(t *testing.T, keys map[string][]byte, current string) Keyring {
	t.Helper()
	k, err := NewKeyring(keys, current, 60*time.Second)
	if err != nil {
		t.Fatalf("NewKeyring: %v", err)
	}
	return k
}

func masterKeys(id string, material string) map[string][]byte {
	return map[string][]byte{id: []byte(material)}
}

func reportCall() Call {
	return Call{
		FullMethod: testMethodReport,
		RouterID:   testRouterID,
		Body: Body{
			CommandID: testCommandID,
			Outcome:   "COMMAND_OUTCOME_SUCCESS",
			Message:   "перезагрузка выполнена",
		},
	}
}

func TestSigningString_MatchesDataModel(t *testing.T) {
	c := reportCall()
	nonce := "AAAAAAAAAAAAAAAAAAAAAA"
	ts := "1798000000"
	sum := sha256.Sum256([]byte(c.Body.Message))
	want := "v1\n" + testMethodReport + "\n" + testRouterID + "\n" + ts + "\n" + nonce + "\n" +
		testCommandID + "\n" + "COMMAND_OUTCOME_SUCCESS" + "\n" + hex.EncodeToString(sum[:])
	if got := SigningString(c, ts, nonce); got != want {
		t.Fatalf("строка подписи:\n%q\nожидалось:\n%q", got, want)
	}
}

func TestSigningString_PollCommandHasEmptyBodyFields(t *testing.T) {
	c := Call{FullMethod: testMethodPoll, RouterID: testRouterID}
	empty := sha256.Sum256(nil)
	want := "v1\n" + testMethodPoll + "\n" + testRouterID + "\n1798000000\nNONCE\n\n\n" + hex.EncodeToString(empty[:])
	if got := SigningString(c, "1798000000", "NONCE"); got != want {
		t.Fatalf("строка подписи PollCommand:\n%q\nожидалось:\n%q", got, want)
	}
}

func TestNewKeyring_Validation(t *testing.T) {
	tests := []struct {
		name    string
		keys    map[string][]byte
		current string
		wantErr bool
	}{
		{"один ключ — допустимо", masterKeys("k1", "m1"), "k1", false},
		{"нет ключей — отказ", map[string][]byte{}, "k1", true},
		{"текущий ключ не найден — отказ", masterKeys("k1", "m1"), "k2", true},
		{"пустой мастер-ключ — отказ", masterKeys("k1", ""), "k1", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewKeyring(tt.keys, tt.current, time.Minute)
			if tt.wantErr && err == nil {
				t.Fatal("ожидалась ошибка")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("неожиданная ошибка: %v", err)
			}
		})
	}
}

func TestSignVerify_RoundTripAndNonceIsFresh(t *testing.T) {
	k := mustKeyring(t, masterKeys("k1", "master-material-1"), "k1")
	c := reportCall()
	m1, err := k.Sign(c, t0)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	m2, err := k.Sign(c, t0)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	if m1.Nonce == m2.Nonce || m1.Sig == m2.Sig {
		t.Fatal("два запроса в одну секунду должны различаться nonce и подписью")
	}
	if err := k.Verify(c, m1, t0); err != nil {
		t.Fatalf("Verify своей подписи: %v", err)
	}
	if m1.KeyID != "k1" || m1.RouterID != testRouterID || m1.TS != "1798000000" {
		t.Fatalf("метаданные: %+v", m1)
	}
}

// TestVerify_R17Table — таблица R17 на итоговой строке подписи (data-model.md).
func TestVerify_R17Table(t *testing.T) {
	k := mustKeyring(t, masterKeys("k1", "master-material-1"), "k1")
	base := reportCall()
	valid, err := k.Sign(base, t0)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}

	tests := []struct {
		name    string
		now     time.Time
		call    func(c Call) Call
		meta    func(m Meta) Meta
		wantErr error // nil — принято
	}{
		{name: "верная подпись", now: t0, wantErr: nil},
		{name: "граница окна: +60 с включительно", now: t0.Add(60 * time.Second), wantErr: nil},
		{name: "граница окна: -60 с включительно", now: t0.Add(-60 * time.Second), wantErr: nil},
		{name: "за окном на 1 с: +61 с", now: t0.Add(61 * time.Second), wantErr: ErrTimestamp},
		{name: "за окном на 1 с: -61 с", now: t0.Add(-61 * time.Second), wantErr: ErrTimestamp},
		{name: "дробная секунда за границей: +60.5 с", now: t0.Add(60500 * time.Millisecond), wantErr: ErrTimestamp},
		{
			name: "чужой метод (PollCommand вместо ReportResult)", now: t0,
			call:    func(c Call) Call { c.FullMethod = testMethodPoll; return c },
			wantErr: ErrSignature,
		},
		{
			name: "чужой роутер в теле подписи", now: t0,
			call:    func(c Call) Call { c.RouterID = "router-2"; return c },
			wantErr: ErrSignature,
		},
		{
			name: "чужой роутер в метаданных", now: t0,
			meta:    func(m Meta) Meta { m.RouterID = "router-2"; return m },
			wantErr: ErrSignature,
		},
		{
			name: "подмена command_id", now: t0,
			call: func(c Call) Call {
				c.Body.CommandID = "0190a7c4-7d3e-7b2a-9c1f-2e4d6a8b0c13"
				return c
			},
			wantErr: ErrSignature,
		},
		{
			name: "подмена outcome (SUCCESS → FAILED)", now: t0,
			call:    func(c Call) Call { c.Body.Outcome = "COMMAND_OUTCOME_FAILED"; return c },
			wantErr: ErrSignature,
		},
		{
			name: "подмена message", now: t0,
			call:    func(c Call) Call { c.Body.Message = "перезагрузка не выполнена"; return c },
			wantErr: ErrSignature,
		},
		{
			name: "подмена nonce", now: t0,
			meta: func(m Meta) Meta {
				m.Nonce = base64.RawURLEncoding.EncodeToString(make([]byte, 16))
				return m
			},
			wantErr: ErrSignature,
		},
		{
			name: "подмена времени внутри окна (ts + 1)", now: t0.Add(time.Second),
			meta: func(m Meta) Meta {
				m.TS = "1798000001"
				return m
			},
			wantErr: ErrSignature,
		},
		{
			name: "ведущий ноль в ts", now: t0,
			meta:    func(m Meta) Meta { m.TS = "0" + m.TS; return m },
			wantErr: ErrFormat,
		},
		{
			name: "знак плюс в ts", now: t0,
			meta:    func(m Meta) Meta { m.TS = "+" + m.TS; return m },
			wantErr: ErrFormat,
		},
		{
			name: "подпись с паддингом '='", now: t0,
			meta:    func(m Meta) Meta { m.Sig += "="; return m },
			wantErr: ErrFormat,
		},
		{
			name: "подпись не base64url", now: t0,
			meta:    func(m Meta) Meta { m.Sig = "!!!" + m.Sig[3:]; return m },
			wantErr: ErrFormat,
		},
		{
			name: "nonce короче 16 байт", now: t0,
			meta: func(m Meta) Meta {
				m.Nonce = base64.RawURLEncoding.EncodeToString(make([]byte, 15))
				return m
			},
			wantErr: ErrFormat,
		},
		{
			name: "идентификатор роутера с пробелом", now: t0,
			call:    func(c Call) Call { c.RouterID = "bad id"; return c },
			meta:    func(m Meta) Meta { m.RouterID = "bad id"; return m },
			wantErr: ErrFormat,
		},
		{
			name: "нет метаданных — ErrMissing", now: t0,
			meta:    func(m Meta) Meta { m.Sig = ""; return m },
			wantErr: ErrMissing,
		},
		{
			name: "неизвестный key-id — ErrKeyID", now: t0,
			meta:    func(m Meta) Meta { m.KeyID = "k9"; return m },
			wantErr: ErrKeyID,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := base
			if tt.call != nil {
				c = tt.call(c)
			}
			m := valid
			if tt.meta != nil {
				m = tt.meta(m)
			}
			err := k.Verify(c, m, tt.now)
			if tt.wantErr == nil {
				if err != nil {
					t.Fatalf("ожидалась успешная проверка: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("ожидался отказ %v, проверка прошла", tt.wantErr)
			}
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("причина %v, ожидалась %v", err, tt.wantErr)
			}
		})
	}
}

// nonCanonicalSigs — те же 32 байта подписи другой записью base64url: у 43 символов 258 бит на 256 бит данных, два младших
// бита последнего символа не используются, нестрогий декодер принимает любые (FR-018: повтор той же подписи иной строкой).
func nonCanonicalSigs(t *testing.T, sig string) []string {
	t.Helper()
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	last := strings.IndexByte(alphabet, sig[len(sig)-1])
	if last < 0 {
		t.Fatalf("символ %q вне алфавита base64url", sig[len(sig)-1])
	}
	var out []string
	for low := 0; low < 4; low++ {
		v := last&^3 | low
		if v == last {
			continue
		}
		out = append(out, sig[:len(sig)-1]+string(alphabet[v]))
	}
	return out
}

func TestVerify_givenNonCanonicalSig_whenVerify_thenErrFormat(t *testing.T) {
	k := mustKeyring(t, masterKeys("k1", "master-material"), "k1")
	c := reportCall()
	m, err := k.Sign(c, t0)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	if err := k.Verify(c, m, t0); err != nil {
		t.Fatalf("каноничная подпись отвергнута: %v", err)
	}
	variants := nonCanonicalSigs(t, m.Sig)
	if len(variants) != 3 {
		t.Fatalf("вариантов записи подписи = %d, ожидалось 3", len(variants))
	}
	for _, v := range variants {
		bad := m
		bad.Sig = v
		if err := k.Verify(c, bad, t0); !errors.Is(err, ErrFormat) {
			t.Errorf("подпись %q (та же, запись иная) принята или отвергнута не ErrFormat: %v", v, err)
		}
	}
}

func TestVerify_TimestampFormatTable(t *testing.T) {
	k := mustKeyring(t, masterKeys("k1", "master-material-1"), "k1")
	c := reportCall()
	valid, err := k.Sign(c, t0)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	for _, bad := range []string{"", "01798000000", " 1798000000", "1798000000 ", "-1798000000", "1798000000.0", "abc"} {
		m := valid
		m.TS = bad
		if err := k.Verify(c, m, t0); err == nil {
			t.Errorf("ts %q принят, ожидался отказ", bad)
		}
	}
}

// TestVerify_RotationKeysByKeyID — два мастер-ключа по идентификатору: прежний ключ принимается по key-id.
func TestVerify_RotationKeysByKeyID(t *testing.T) {
	c := reportCall()
	old := mustKeyring(t, map[string][]byte{"k1": []byte("old-master")}, "k1")
	signed, err := old.Sign(c, t0)
	if err != nil {
		t.Fatalf("Sign старым ключом: %v", err)
	}
	rotated := mustKeyring(t, map[string][]byte{
		"k1": []byte("old-master"),
		"k2": []byte("new-master"),
	}, "k2")
	if err := rotated.Verify(c, signed, t0); err != nil {
		t.Fatalf("прежний ключ по key-id k1 должен проходить: %v", err)
	}
	relabeled := signed
	relabeled.KeyID = "k2"
	if err := rotated.Verify(c, relabeled, t0); !errors.Is(err, ErrSignature) {
		t.Fatalf("подпись старым ключом с key-id k2: ожидался ErrSignature, получено %v", err)
	}

	foreign := mustKeyring(t, map[string][]byte{"k2": []byte("new-master")}, "k2")
	if err := foreign.Verify(c, signed, t0); !errors.Is(err, ErrKeyID) {
		t.Fatalf("ключ k1 отсутствует у проверяющего: ожидался ErrKeyID, получено %v", err)
	}
}

func TestVerify_OtherMasterKeyRejected(t *testing.T) {
	c := reportCall()
	signer := mustKeyring(t, masterKeys("k1", "master-A"), "k1")
	checker := mustKeyring(t, masterKeys("k1", "master-B"), "k1")
	m, err := signer.Sign(c, t0)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	if err := checker.Verify(c, m, t0); !errors.Is(err, ErrSignature) {
		t.Fatalf("другой мастер-ключ: ожидался ErrSignature, получено %v", err)
	}
}

func TestSign_RejectsInvalidRouterID(t *testing.T) {
	k := mustKeyring(t, masterKeys("k1", "master-material-1"), "k1")
	c := reportCall()
	c.RouterID = strings.Repeat("r", 65)
	if _, err := k.Sign(c, t0); err == nil {
		t.Fatal("идентификатор длиннее 64 символов: ожидалась ошибка Sign")
	}
}

func TestDeriveRouterKey_IsPerRouter(t *testing.T) {
	master := []byte("master-material-1")
	a := DeriveRouterKey(master, "router-1")
	b := DeriveRouterKey(master, "router-2")
	if len(a) != sha256.Size {
		t.Fatalf("длина ключа роутера %d, ожидалось %d", len(a), sha256.Size)
	}
	if string(a) == string(b) {
		t.Fatal("ключи двух роутеров совпали")
	}
}

func BenchmarkVerify(b *testing.B) {
	k, err := NewKeyring(map[string][]byte{
		"k1": []byte("master-material-1"),
		"k2": []byte("master-material-2"),
	}, "k2", 60*time.Second)
	if err != nil {
		b.Fatal(err)
	}
	c := reportCall()
	m, err := k.Sign(c, t0)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := k.Verify(c, m, t0); err != nil {
			b.Fatal(err)
		}
	}
}
