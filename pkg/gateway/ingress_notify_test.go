package gateway

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/sipeed/picoclaw/pkg/bus"
	"github.com/sipeed/picoclaw/pkg/config"
)

func TestSetupIngressNotifyDisabledByDefaultAndSwapsOnReload(t *testing.T) {
	msgBus := bus.NewMessageBus()
	defer msgBus.Close()
	cfg := config.DefaultConfig()
	s := &services{}

	setupIngressNotify(cfg, msgBus, s)
	if s.IngressNotifier != nil {
		t.Fatal("notifier must not exist when ingress_notify is disabled")
	}

	cfg.Gateway.IngressNotify = config.IngressNotifyConfig{Enabled: true, ChatID: "123456789"}
	setupIngressNotify(cfg, msgBus, s)
	first := s.IngressNotifier
	if first == nil {
		t.Fatal("notifier not created when enabled")
	}

	setupIngressNotify(cfg, msgBus, s)
	if s.IngressNotifier == nil || s.IngressNotifier == first {
		t.Fatal("reload must replace the notifier")
	}
	first.Notify("mqtt", bus.InboundMessage{}) // stopped notifier is a safe no-op

	cfg.Gateway.IngressNotify.Enabled = false
	setupIngressNotify(cfg, msgBus, s)
	if s.IngressNotifier != nil {
		t.Fatal("disabling via reload must retire the notifier")
	}
}

func TestEffectiveIngressNotifySidecar(t *testing.T) {
	home := t.TempDir()
	t.Setenv(config.EnvHome, home)
	cfg := config.DefaultConfig()
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(home, config.IngressNotifySidecarFile), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	// No sidecar: config.json block is used (disabled by default).
	if got := effectiveIngressNotify(cfg); got.Enabled {
		t.Fatalf("default must be disabled: %+v", got)
	}
	cfg.Gateway.IngressNotify = config.IngressNotifyConfig{Enabled: true, ChatID: "from-config"}
	if got := effectiveIngressNotify(cfg); got.ChatID != "from-config" {
		t.Fatalf("config.json block ignored: %+v", got)
	}

	// Sidecar fully replaces the config.json block.
	write(`{"enabled":true,"chat_id":"123456789","exclude_channels":["pico"]}`)
	got := effectiveIngressNotify(cfg)
	if !got.Enabled || got.ChatID != "123456789" || len(got.ExcludeChannels) != 1 {
		t.Fatalf("sidecar not applied: %+v", got)
	}

	// An invalid sidecar fails closed even when config.json enables the feature.
	write(`{"enabled":true,"typo":1}`)
	if got := effectiveIngressNotify(cfg); got.Enabled {
		t.Fatalf("invalid sidecar must disable the feature: %+v", got)
	}
}

func TestSetupIngressNotifyFromSidecar(t *testing.T) {
	home := t.TempDir()
	t.Setenv(config.EnvHome, home)
	msgBus := bus.NewMessageBus()
	defer msgBus.Close()
	s := &services{}

	setupIngressNotify(config.DefaultConfig(), msgBus, s)
	if s.IngressNotifier != nil {
		t.Fatal("notifier must not exist without activation")
	}
	if err := os.WriteFile(filepath.Join(home, config.IngressNotifySidecarFile),
		[]byte(`{"enabled":true,"chat_id":"123456789"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	setupIngressNotify(config.DefaultConfig(), msgBus, s)
	if s.IngressNotifier == nil {
		t.Fatal("sidecar activation did not create the notifier")
	}
	s.IngressNotifier.Stop()
}
