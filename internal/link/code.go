package link

import (
	"crypto/rand"
	"fmt"
	"math/big"
	"strings"
)

// DefaultCodeLength is used when the configured code length is not positive.
const DefaultCodeLength = 7

const codeAlphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

// GenerateCode returns a random base62 code of length n.
func GenerateCode(n int) (string, error) {
	if n <= 0 {
		return "", fmt.Errorf("code length must be positive: %d", n)
	}

	limit := big.NewInt(int64(len(codeAlphabet)))
	var code strings.Builder
	code.Grow(n)

	for range n {
		index, err := rand.Int(rand.Reader, limit)
		if err != nil {
			return "", fmt.Errorf("read random source: %w", err)
		}
		code.WriteByte(codeAlphabet[index.Int64()])
	}

	return code.String(), nil
}
