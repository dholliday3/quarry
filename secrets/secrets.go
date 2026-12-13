// Package secrets keeps credentials out of source configs. A config value
// "secret:NAME" names a secret stored encrypted (XChaCha20-Poly1305 under
// QUARRY_MASTER_KEY); "env:QUARRY_SOURCE_NAME" names an environment
// variable, allowed only with the QUARRY_SOURCE_ prefix so a config cannot
// read the server's own settings.
package secrets

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"

	"golang.org/x/crypto/chacha20poly1305"

	"github.com/dholliday3/quarry/store"
)

// EnvPrefix is the only environment a config may reference.
const EnvPrefix = "QUARRY_SOURCE_"

var ErrNoKey = errors.New("QUARRY_MASTER_KEY is not set, so secrets cannot be stored")

type Secrets struct {
	Store store.Backend
	key   []byte
}

// New takes the master key as 64 hex characters; empty disables stored
// secrets (env: references still work).
func New(st store.Backend, hexKey string) (*Secrets, error) {
	s := &Secrets{Store: st}
	if hexKey = strings.TrimSpace(hexKey); hexKey != "" {
		k, err := hex.DecodeString(hexKey)
		if err != nil || len(k) != chacha20poly1305.KeySize {
			return nil, errors.New("QUARRY_MASTER_KEY must be 32 bytes as 64 hex characters")
		}
		s.key = k
	}
	return s, nil
}

func aad(tenantID, name string) []byte { return []byte(tenantID + "\x1f" + name) }

func (s *Secrets) Put(ctx context.Context, tenantID, name, value string) error {
	if s.key == nil {
		return ErrNoKey
	}
	if name == "" || value == "" {
		return errors.New("secret name and value are required")
	}
	aead, _ := chacha20poly1305.NewX(s.key)
	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return err
	}
	return s.Store.PutSecret(ctx, tenantID, name, nonce, aead.Seal(nil, nonce, []byte(value), aad(tenantID, name)))
}

func (s *Secrets) Get(ctx context.Context, tenantID, name string) (string, error) {
	if s.key == nil {
		return "", ErrNoKey
	}
	nonce, ct, err := s.Store.GetSecret(ctx, tenantID, name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return "", fmt.Errorf("secret %q does not exist", name)
		}
		return "", err
	}
	aead, _ := chacha20poly1305.NewX(s.key)
	plain, err := aead.Open(nil, nonce, ct, aad(tenantID, name))
	if err != nil {
		return "", errors.New("a stored secret could not be decrypted; was QUARRY_MASTER_KEY changed?")
	}
	return string(plain), nil
}

// Resolve returns config with every "secret:" and "env:" string replaced by
// its value.
func (s *Secrets) Resolve(ctx context.Context, tenantID string, config json.RawMessage) (json.RawMessage, error) {
	if len(config) == 0 {
		return config, nil
	}
	var v any
	if err := json.Unmarshal(config, &v); err != nil {
		return nil, fmt.Errorf("source config: %w", err)
	}
	v, err := s.walk(ctx, tenantID, v)
	if err != nil {
		return nil, err
	}
	return json.Marshal(v)
}

func (s *Secrets) walk(ctx context.Context, tenantID string, v any) (any, error) {
	switch x := v.(type) {
	case string:
		return s.value(ctx, tenantID, x)
	case []any:
		for i := range x {
			r, err := s.walk(ctx, tenantID, x[i])
			if err != nil {
				return nil, err
			}
			x[i] = r
		}
	case map[string]any:
		for k := range x {
			r, err := s.walk(ctx, tenantID, x[k])
			if err != nil {
				return nil, err
			}
			x[k] = r
		}
	}
	return v, nil
}

func (s *Secrets) value(ctx context.Context, tenantID, ref string) (string, error) {
	switch {
	case strings.HasPrefix(ref, "secret:"):
		return s.Get(ctx, tenantID, strings.TrimPrefix(ref, "secret:"))
	case strings.HasPrefix(ref, "env:"):
		name := strings.TrimPrefix(ref, "env:")
		if !strings.HasPrefix(name, EnvPrefix) {
			return "", fmt.Errorf("config may only reference environment variables starting with %s", EnvPrefix)
		}
		val := os.Getenv(name)
		if val == "" {
			return "", fmt.Errorf("environment variable %s is not set", name)
		}
		return val, nil
	}
	return ref, nil
}
