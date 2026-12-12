package tools

import (
	"context"
	"github.com/sipeed/picoclaw/pkg/media"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInboxScope(t *testing.T) {
	tool := InboxTool{Workspace: t.TempDir(), Helpers: os.Getenv("PICOCLAW_TEST_HELPERS")}
	dir := filepath.Join(tool.Workspace, media.TelegramInbox("telegram", "chat", "sender"))
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "invoice.txt"), []byte("invoice number banana"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("invoice.txt", filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	ctx := WithToolInboundContext(context.Background(), "telegram", "chat", "", "")
	own := WithInboxSender(ctx, "sender")
	for _, c := range []context.Context{ctx, WithInboxSender(ctx, "other"), WithInboxSender(context.Background(), "sender")} {
		if !tool.Execute(c, map[string]any{"action": "search"}).IsError {
			t.Fatal("unscoped search")
		}
	}
	for _, name := range []string{"../invoice.txt", "link", ".inbox.sqlite3", "/etc/passwd"} {
		if !tool.Execute(own, map[string]any{"action": "read", "filename": name}).IsError {
			t.Fatal(name)
		}
	}
	if tool.Helpers != "" {
		for _, a := range []map[string]any{{"action": "search", "query": "banana"}, {"action": "read", "filename": filepath.Join(dir, "invoice.txt")}} {
			r := tool.Execute(own, a)
			if r.IsError || !strings.Contains(r.ForLLM, "invoice.txt") {
				t.Fatal(r.ForLLM)
			}
		}
	}
}
