package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/sipeed/picoclaw/pkg/logger"
	"github.com/sipeed/picoclaw/pkg/netbind"
)

const DefaultGatewayLogLevel = "warn"

type GatewayConfig struct {
	Host          string              `json:"host"                    env:"PICOCLAW_GATEWAY_HOST"`
	Port          int                 `json:"port"                    env:"PICOCLAW_GATEWAY_PORT"`
	HotReload     bool                `json:"hot_reload"              env:"PICOCLAW_GATEWAY_HOT_RELOAD"`
	LogLevel      string              `json:"log_level,omitempty"     env:"PICOCLAW_LOG_LEVEL"`
	IngressNotify IngressNotifyConfig `json:"ingress_notify,omitzero"`
}

// Defaults and limits for IngressNotifyConfig.
const (
	DefaultIngressNotifyChannel      = "telegram"
	DefaultIngressNotifyPreviewRunes = 200
	MaxIngressNotifyPreviewRunes     = 500
	DefaultIngressNotifyDedupSeconds = 60
	DefaultIngressNotifyQueueSize    = 32
	MaxIngressNotifyQueueSize        = 1024
)

// IngressNotifyConfig controls the opt-in deterministic notice that the
// gateway sends to a fixed chat whenever an authorized message arrives from an
// external (non-Telegram) channel. It is disabled unless Enabled is true.
type IngressNotifyConfig struct {
	Enabled bool `json:"enabled,omitempty"`
	// Channel is the configured channel name that delivers the notice (default "telegram").
	Channel string `json:"channel,omitempty"`
	// ChatID is the destination chat on Channel. Required when Enabled.
	ChatID string `json:"chat_id,omitempty"`
	// PreviewRunes bounds the message preview (default 200, max 500).
	PreviewRunes int `json:"preview_runes,omitempty"`
	// DedupSeconds is the duplicate-suppression window. 0 uses the default
	// (60); a negative value disables deduplication.
	DedupSeconds int `json:"dedup_seconds,omitempty"`
	// QueueSize bounds pending notices before new ones are dropped (default 32, max 1024).
	QueueSize int `json:"queue_size,omitempty"`
	// ExcludeChannels lists additional channel names or types that never produce a notice.
	ExcludeChannels []string `json:"exclude_channels,omitempty"`
}

// IngressNotifySidecarFile is the optional standalone file, next to config.json,
// that can carry the IngressNotifyConfig instead of gateway.ingress_notify.
const IngressNotifySidecarFile = "ingress_notify.json"

// LoadIngressNotifySidecar reads <dir>/ingress_notify.json. It exists for
// deployments where another binary that parses config.json strictly (for
// example an older console launcher) rejects unknown keys, so the setting
// cannot live in config.json. found is false when the file does not exist;
// unknown fields or malformed JSON return an error.
func LoadIngressNotifySidecar(dir string) (cfg IngressNotifyConfig, found bool, err error) {
	path := filepath.Join(dir, IngressNotifySidecarFile)
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return IngressNotifyConfig{}, false, nil
	}
	if err != nil {
		return IngressNotifyConfig{}, true, fmt.Errorf("read %s: %w", path, err)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return IngressNotifyConfig{}, true, fmt.Errorf("parse %s: %w", path, err)
	}
	return cfg, true, nil
}

// Normalized returns a copy with defaults applied and limits enforced.
func (c IngressNotifyConfig) Normalized() IngressNotifyConfig {
	c.Channel = strings.TrimSpace(c.Channel)
	if c.Channel == "" {
		c.Channel = DefaultIngressNotifyChannel
	}
	c.ChatID = strings.TrimSpace(c.ChatID)
	if c.PreviewRunes <= 0 {
		c.PreviewRunes = DefaultIngressNotifyPreviewRunes
	}
	c.PreviewRunes = min(c.PreviewRunes, MaxIngressNotifyPreviewRunes)
	if c.DedupSeconds == 0 {
		c.DedupSeconds = DefaultIngressNotifyDedupSeconds
	}
	if c.QueueSize <= 0 {
		c.QueueSize = DefaultIngressNotifyQueueSize
	}
	c.QueueSize = min(c.QueueSize, MaxIngressNotifyQueueSize)
	return c
}

func canonicalGatewayLogLevel(level logger.LogLevel) string {
	switch level {
	case logger.DEBUG:
		return "debug"
	case logger.INFO:
		return "info"
	case logger.WARN:
		return "warn"
	case logger.ERROR:
		return "error"
	case logger.FATAL:
		return "fatal"
	default:
		return DefaultGatewayLogLevel
	}
}

func normalizeGatewayLogLevel(logLevel string) string {
	if level, ok := logger.ParseLevel(logLevel); ok {
		return canonicalGatewayLogLevel(level)
	}
	return DefaultGatewayLogLevel
}

// EffectiveGatewayLogLevel returns the normalized runtime log level from a loaded config.
// Invalid or empty values fall back to the package default.
func EffectiveGatewayLogLevel(cfg *Config) string {
	if cfg == nil {
		return DefaultGatewayLogLevel
	}
	return normalizeGatewayLogLevel(cfg.Gateway.LogLevel)
}

func resolveGatewayHostFromEnv(baseHost string) (string, error) {
	envHost, ok := os.LookupEnv(EnvGatewayHost)
	if !ok {
		return normalizeGatewayHostInput(baseHost)
	}

	envHost = strings.TrimSpace(envHost)
	if envHost == "" {
		return normalizeGatewayHostInput(baseHost)
	}

	return normalizeGatewayHostInput(envHost)
}

func normalizeGatewayHostInput(host string) (string, error) {
	host = strings.TrimSpace(host)
	if host == "" {
		host = strings.TrimSpace(DefaultConfig().Gateway.Host)
	}
	if host == "" {
		host = "localhost"
	}
	return netbind.NormalizeHostInput(host)
}

// ResolveGatewayLogLevel reads the configured gateway log level without triggering
// the full config loader, so startup code can apply logging before config load logs run.
// The PICOCLAW_LOG_LEVEL environment variable overrides the file value.
func ResolveGatewayLogLevel(path string) string {
	cfg := struct {
		Gateway GatewayConfig `json:"gateway"`
	}{
		Gateway: GatewayConfig{LogLevel: DefaultGatewayLogLevel},
	}

	data, err := os.ReadFile(path)
	if err == nil {
		if err := json.Unmarshal(data, &cfg); err != nil {
			logger.WarnCF("config", "failed to parse gateway config, using defaults", map[string]any{
				"path":  path,
				"error": err.Error(),
			})
		}
	}

	if envLevel := os.Getenv("PICOCLAW_LOG_LEVEL"); envLevel != "" {
		cfg.Gateway.LogLevel = envLevel
	}

	return normalizeGatewayLogLevel(cfg.Gateway.LogLevel)
}
