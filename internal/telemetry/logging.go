package telemetry

import (
	"fmt"
	"io"
	"log/slog"
	"strings"
)

// NewLogger builds the process logger. Records carry stable attribute keys
// (see the Attr* constants) so logs can be joined with metrics and traces.
func NewLogger(w io.Writer, level, format string) (*slog.Logger, error) {
	var lv slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lv = slog.LevelDebug
	case "info", "":
		lv = slog.LevelInfo
	case "warn":
		lv = slog.LevelWarn
	case "error":
		lv = slog.LevelError
	default:
		return nil, fmt.Errorf("telemetry: unknown log level %q", level)
	}
	opts := &slog.HandlerOptions{Level: lv}
	switch format {
	case "json", "":
		return slog.New(slog.NewJSONHandler(w, opts)), nil
	case "text":
		return slog.New(slog.NewTextHandler(w, opts)), nil
	}
	return nil, fmt.Errorf("telemetry: unknown log format %q", format)
}

// Stable log attribute keys.
const (
	AttrTenant     = "tenant"
	AttrConnection = "connection"
	AttrObjectType = "object_type"
	AttrExternalID = "external_id"
	AttrEntity     = "entity"
	AttrIntent     = "intent"
	AttrFence      = "fence"
	AttrStream     = "stream"
	AttrClass      = "class"
	AttrPipeline   = "pipeline"
	AttrComponent  = "component"
)
