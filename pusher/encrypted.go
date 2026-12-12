package pusher

import (
	"encoding/base64"
	"encoding/json"
	"strings"
)

const (
	encryptedPrefix = "private-encrypted-"
	secretboxNonce  = 24
	secretboxTag    = 16
)

func encryptedChannel(name string) bool {
	return strings.HasPrefix(name, encryptedPrefix)
}

// The publisher and subscriber own the keys. The gateway validates the wire
// envelope, not the encrypted message. Re-encoding keeps unknown fields out
// of outgoing frames and the recipient policy callback.
func normalizeCiphertext(data string) (string, error) {
	var envelope struct {
		Nonce      string `json:"nonce"`
		Ciphertext string `json:"ciphertext"`
	}
	if json.Unmarshal([]byte(data), &envelope) != nil {
		return "", ErrInvalid
	}
	nonce, err := base64.StdEncoding.Strict().DecodeString(envelope.Nonce)
	if err != nil || len(nonce) != secretboxNonce {
		return "", ErrInvalid
	}
	ciphertext, err := base64.StdEncoding.Strict().DecodeString(envelope.Ciphertext)
	if err != nil || len(ciphertext) < secretboxTag {
		return "", ErrInvalid
	}
	// Go accepts CR and LF even in strict mode. Echo's decoder rejects them.
	if len(envelope.Nonce) != base64.StdEncoding.EncodedLen(len(nonce)) {
		envelope.Nonce = base64.StdEncoding.EncodeToString(nonce)
	}
	if len(envelope.Ciphertext) != base64.StdEncoding.EncodedLen(len(ciphertext)) {
		envelope.Ciphertext = base64.StdEncoding.EncodeToString(ciphertext)
	}
	clean, err := json.Marshal(envelope)
	return string(clean), err
}
