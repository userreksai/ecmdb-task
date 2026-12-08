package varcrypt

import (
	"crypto/sha256"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setKey(raw string) {
	keyOnce = sync.Once{}
	keyOnce.Do(func() {})
	if raw == "" {
		key = nil
		return
	}
	sum := sha256.Sum256([]byte(raw))
	key = sum[:]
}

func TestEncryptDecryptRoundTrip(t *testing.T) {
	setKey("k1")
	vars, err := EncryptSecrets([]Variable{{Key: "PASS", Value: "s3cret", Secret: true}, {Key: "ENV", Value: "prod"}})
	require.NoError(t, err)
	assert.True(t, IsEncrypted(vars[0].Value), "敏感变量应被加密")
	assert.Equal(t, "prod", vars[1].Value, "普通变量保持明文")

	raw := `[{"key":"PASS","value":"` + vars[0].Value + `","secret":true},{"key":"ENV","value":"prod","secret":false}]`
	plain, secrets, err := DecryptJSON(raw)
	require.NoError(t, err)
	assert.Contains(t, plain, `"value":"s3cret"`)
	assert.Equal(t, []string{"s3cret"}, secrets)
}

func TestDecryptWithoutKey(t *testing.T) {
	setKey("k1")
	enc, err := EncryptValue("x")
	require.NoError(t, err)
	setKey("")
	_, _, err = DecryptJSON(`[{"key":"P","value":"` + enc + `","secret":true}]`)
	require.ErrorIs(t, err, ErrMissingKey)
}

func TestWrongKey(t *testing.T) {
	setKey("k1")
	enc, _ := EncryptValue("x")
	setKey("k2")
	_, err := DecryptValue(enc)
	require.Error(t, err)
}

func TestNoKeyKeepsPlain(t *testing.T) {
	setKey("")
	out, err := EncryptValue("plain")
	require.NoError(t, err)
	assert.Equal(t, "plain", out)
}

func TestDecryptNonVariableJSON(t *testing.T) {
	setKey("")
	out, secrets, err := DecryptJSON("not json")
	require.NoError(t, err)
	assert.Equal(t, "not json", out)
	assert.Nil(t, secrets)
}
