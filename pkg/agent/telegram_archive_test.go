package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sipeed/picoclaw/pkg/bus"
	"github.com/sipeed/picoclaw/pkg/config"
	"github.com/sipeed/picoclaw/pkg/media"
	"github.com/sipeed/picoclaw/pkg/paperless"
	"github.com/sipeed/picoclaw/pkg/session"
	"github.com/sipeed/picoclaw/pkg/tools"
)

func TestTelegramArchiveContext(t *testing.T) {
	dir := t.TempDir()
	cfg := config.PaperlessConfig{Enabled: true, AutoArchive: true, BaseURL: "https://archive.example", PublicURL: "https://archive.example", QueueDir: filepath.Join(dir, "queue"), TokenFile: filepath.Join(dir, "token")}
	store := media.NewFileMediaStore()
	archive, err := paperless.New(cfg, store, nil)
	if err != nil {
		t.Fatal(err)
	}
	msg := bus.InboundMessage{Context: bus.InboundContext{Channel: "telegram", ChatType: "direct", ChatID: "123", SenderID: "123", MessageID: "7"}, Content: "please review [file] [image: photo 2]"}
	for name, data := range map[string]string{"bill.pdf": "%PDF-1.4\ntest", "photo.jpg": "\xff\xd8\xff\xe0test"} {
		path := filepath.Join(dir, name)
		if err = os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		ref, err := store.Store(path, media.MediaMeta{Filename: name, Source: "telegram"}, "scope")
		if err != nil {
			t.Fatal(err)
		}
		msg.Media = append(msg.Media, ref)
	}
	ctx := context.Background()
	if err = archive.Capture(ctx, msg); err != nil {
		t.Fatal(err)
	}
	al := &AgentLoop{}
	al.paperless.Store(archive)
	turn := al.prepareInboundMessageForAgent(ctx, msg)
	if !strings.HasPrefix(turn.Content, msg.Content) || len(turn.Media) != 2 || strings.Count(turn.Content, `"job_id"`) != 2 || !strings.Contains(turn.Content, "bill.pdf") || !strings.Contains(turn.Content, "photo.jpg") || !strings.Contains(turn.Content, "queued") {
		t.Fatal(turn.Content)
	}
	if err = store.ReleaseAll("scope"); err != nil {
		t.Fatal(err)
	}
	reopened, err := paperless.New(cfg, store, nil)
	if err != nil {
		t.Fatal(err)
	}
	status := tools.NewPaperlessTools(reopened, dir, true, nil)[1]
	scope := &session.SessionScope{Account: "default"}
	private := tools.WithToolSessionContext(tools.WithToolContext(ctx, "telegram", "123"), "main", "test", scope)
	result := status.Execute(private, nil)
	if result.IsError || !strings.Contains(result.ForLLM, "bill.pdf") {
		t.Fatal(result.ForLLM)
	}
	for _, other := range []context.Context{tools.WithToolContext(ctx, "telegram", "456"), tools.WithToolContext(ctx, "mqtt", "123"), tools.WithToolSessionContext(private, "main", "test", &session.SessionScope{Account: "other"})} {
		if !status.Execute(other, nil).IsError {
			t.Fatal("cross-chat archive lookup")
		}
	}
	reply := bus.InboundMessage{Context: msg.Context, Content: "which document?"}
	reply.Context.MessageID = "8"
	if reopened.WithAttachmentContext(reply) != reply.Content {
		t.Fatal("unrelated text annotated")
	}
	reply.Context.ReplyToMessageID = "7"
	if !strings.Contains(reopened.WithAttachmentContext(reply), "bill.pdf") {
		t.Fatal("reply lost its attachment")
	}
}

func TestTelegramInboxFollowUp(t *testing.T) {
	workspace := t.TempDir()
	dir := media.TelegramInbox("telegram", "123", "123")
	if err := os.MkdirAll(filepath.Join(workspace, dir), 0700); err != nil {
		t.Fatal(err)
	}
	cb := &ContextBuilder{workspace: workspace}
	if !strings.Contains(cb.buildDynamicContext("telegram", "123", "123", ""), dir) {
		t.Fatal("inbox missing from follow-up context")
	}
	if strings.Contains(cb.buildDynamicContext("telegram", "123", "456", ""), dir) {
		t.Fatal("another sender's inbox was suggested")
	}
}
