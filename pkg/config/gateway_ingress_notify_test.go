package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestIngressNotifyConfigDefaultsDisabledAndOmitted(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.Gateway.IngressNotify.Enabled {
		t.Fatal("ingress_notify must be disabled by default")
	}
	data, err := json.Marshal(cfg.Gateway)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "ingress_notify") {
		t.Fatalf("disabled default should be omitted from output: %s", data)
	}
}

func TestIngressNotifyConfigParseAndNormalize(t *testing.T) {
	var g GatewayConfig
	raw := `{"host":"localhost","ingress_notify":{"enabled":true,"chat_id":" 123456789 ","preview_runes":9999,"queue_size":5000}}`
	if err := json.Unmarshal([]byte(raw), &g); err != nil {
		t.Fatal(err)
	}
	n := g.IngressNotify.Normalized()
	if !n.Enabled || n.ChatID != "123456789" || n.Channel != DefaultIngressNotifyChannel {
		t.Fatalf("unexpected normalized config: %+v", n)
	}
	if n.PreviewRunes != MaxIngressNotifyPreviewRunes || n.QueueSize != MaxIngressNotifyQueueSize {
		t.Fatalf("limits not enforced: %+v", n)
	}
	if n.DedupSeconds != DefaultIngressNotifyDedupSeconds {
		t.Fatalf("dedup default = %d", n.DedupSeconds)
	}
	off := IngressNotifyConfig{DedupSeconds: -1}.Normalized()
	if off.DedupSeconds != -1 || off.PreviewRunes != DefaultIngressNotifyPreviewRunes ||
		off.QueueSize != DefaultIngressNotifyQueueSize {
		t.Fatalf("unexpected defaults: %+v", off)
	}
}

func TestLoadIngressNotifySidecar(t *testing.T) {
	dir := t.TempDir()

	if _, found, err := LoadIngressNotifySidecar(dir); found || err != nil {
		t.Fatalf("absent sidecar: found=%v err=%v", found, err)
	}

	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, IngressNotifySidecarFile), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	write(`{"enabled":true,"chat_id":"123456789","exclude_channels":["pico"]}`)
	cfg, found, err := LoadIngressNotifySidecar(dir)
	if err != nil || !found || !cfg.Enabled || cfg.ChatID != "123456789" || len(cfg.ExcludeChannels) != 1 {
		t.Fatalf("valid sidecar: %+v found=%v err=%v", cfg, found, err)
	}

	write(`{"enabled":true,"chat_idd":"1"}`) // typo must not silently disable/alter behavior
	if _, found, err := LoadIngressNotifySidecar(dir); !found || err == nil {
		t.Fatalf("unknown field must be an error: found=%v err=%v", found, err)
	}

	write(`{not json`)
	if _, found, err := LoadIngressNotifySidecar(dir); !found || err == nil {
		t.Fatalf("malformed JSON must be an error: found=%v err=%v", found, err)
	}
}
