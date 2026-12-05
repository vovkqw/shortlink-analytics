package observability

import (
	"io"
	"log/slog"
	"os"
	"strings"
)

// New создаёт JSON-логгер с полями service и version в каждой записи.
// Неизвестный уровень не считается ошибкой: используется info.
func New(level, service, version string) *slog.Logger {
	return newWithWriter(level, service, version, os.Stdout)
}

func newWithWriter(level, service, version string, w io.Writer) *slog.Logger {
	var lvl slog.Level

	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}

	levelVar := new(slog.LevelVar)
	levelVar.Set(lvl)

	handler := slog.NewJSONHandler(w, &slog.HandlerOptions{
		AddSource: false,
		Level:     levelVar,
	})

	return slog.New(handler).With("service", service, "version", version)
}
