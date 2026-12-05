package link

import "testing"

func TestGenerateCodeLength(t *testing.T) {
	code, err := GenerateCode(7)
	if err != nil {
		t.Fatalf("GenerateCode(7) error = %v", err)
	}
	if got, want := len(code), 7; got != want {
		t.Fatalf("len(GenerateCode(7)) = %d, want %d", got, want)
	}
}

func TestGenerateCodeBase62(t *testing.T) {
	code, err := GenerateCode(128)
	if err != nil {
		t.Fatalf("GenerateCode(128) error = %v", err)
	}

	for _, ch := range []byte(code) {
		switch {
		case ch >= '0' && ch <= '9':
		case ch >= 'A' && ch <= 'Z':
		case ch >= 'a' && ch <= 'z':
		default:
			t.Fatalf("GenerateCode returned non-base62 character %q in %q", ch, code)
		}
	}
}

func TestGenerateCodeUnique(t *testing.T) {
	const count = 10_000

	seen := make(map[string]struct{}, count)
	for range count {
		code, err := GenerateCode(7)
		if err != nil {
			t.Fatalf("GenerateCode(7) error = %v", err)
		}
		if _, ok := seen[code]; ok {
			t.Fatalf("GenerateCode returned duplicate code %q", code)
		}
		seen[code] = struct{}{}
	}
}

func TestGenerateCodeInvalidLength(t *testing.T) {
	for _, n := range []int{0, -1, -100} {
		if _, err := GenerateCode(n); err == nil {
			t.Fatalf("GenerateCode(%d) error = nil, want error", n)
		}
	}
}
