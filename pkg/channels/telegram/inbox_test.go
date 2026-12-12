package telegram

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mymmrac/telego"
	ta "github.com/mymmrac/telego/telegoapi"
	"github.com/stretchr/testify/require"

	"github.com/sipeed/picoclaw/pkg/config"
	"github.com/sipeed/picoclaw/pkg/media"
	"github.com/sipeed/picoclaw/pkg/paperless"
	"github.com/sipeed/picoclaw/pkg/tools/fs"
)

func TestTelegramInbox(t *testing.T) {
	ctx := context.Background()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch filepath.Base(r.URL.Path) {
		case "csv":
			w.Write([]byte("item,price\napple,3\n"))
		case "pdf":
			w.Write([]byte("%PDF-1.4\ntest"))
		case "clip":
			w.Write([]byte{0, 1, 2, 3})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	files := []string{"csv", "pdf", "clip", "missing"}
	caller := &stubCaller{callFn: func(_ context.Context, _ string, _ *ta.RequestData) (*ta.Response, error) {
		id := files[0]
		files = files[1:]
		data, err := json.Marshal(telego.File{FileID: id, FilePath: id})
		return &ta.Response{Ok: true, Result: data}, err
	}}
	bot, err := telego.NewBot(testToken, telego.WithAPIServer(server.URL), telego.WithAPICaller(caller), telego.WithDiscardLogger())
	require.NoError(t, err)
	messages, ch := newMediaGroupTestChannel(0)
	ch.bot = bot
	ch.workspace = t.TempDir()
	store := media.NewFileMediaStore()
	ch.SetMediaStore(store)
	archive, err := paperless.New(config.PaperlessConfig{AutoArchive: true, Enabled: true, BaseURL: "https://example.invalid", PublicURL: "https://example.invalid", QueueDir: filepath.Join(t.TempDir(), "queue"), TokenFile: "unused"}, store, nil)
	require.NoError(t, err)
	ch.SetInboundHandler(archive.Capture)
	csv := testMediaGroupMessage("")
	csv.MessageID = 42
	csv.Caption = "sum prices"
	csv.Document = &telego.Document{FileID: "csv", FileName: "../../my list.csv"}
	pdf := testMediaGroupMessage("")
	pdf.MessageID = 43
	pdf.Document = &telego.Document{FileID: "pdf", FileName: "invoice.pdf"}
	clip := testMediaGroupMessage("")
	clip.MessageID = 44
	clip.Animation = &telego.Animation{FileID: "clip"}
	clip.Document = &telego.Document{FileID: "clip"}
	require.NoError(t, ch.handleMessages(ctx, []*telego.Message{&csv, &pdf, &clip}))
	msg := <-messages.InboundChan()
	require.Len(t, msg.Media, 3)
	require.Contains(t, msg.Content, "sum prices")
	require.Contains(t, msg.Content, "my_list.csv")
	require.Contains(t, archive.WithAttachmentContext(msg), "invoice.pdf")
	require.NotContains(t, archive.TelegramAttachments(msg.Context), "my_list.csv")
	path, meta, err := store.ResolveWithMeta(msg.Media[0])
	require.NoError(t, err)
	require.Equal(t, media.CleanupPolicyForgetOnly, meta.CleanupPolicy)
	relative, err := filepath.Rel(ch.workspace, path)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(relative, "inbox/telegram-"))
	require.Contains(t, msg.Content, relative)
	require.NoError(t, store.ReleaseAll(msg.MediaScope))
	reader := fstools.NewReadFileTool(ch.workspace, true, 0)
	result := reader.Execute(ctx, map[string]any{"path": relative})
	require.False(t, result.IsError, result.ForLLM)
	require.Contains(t, result.ForLLM, "apple,3")
	ch.SetMediaStore(media.NewFileMediaStore())
	reply := testMediaGroupMessage("")
	reply.Text = "use this"
	reply.MessageID = 45
	reply.ReplyToMessage = &csv
	require.NoError(t, ch.handleMessage(ctx, &reply))
	require.Contains(t, (<-messages.InboundChan()).Content, relative)
	require.NoError(t, ch.handleMessage(ctx, &csv))
	require.Contains(t, (<-messages.InboundChan()).Content, "download failed")
}

func TestInboxRetriesAndIsolation(t *testing.T) {
	workspace := t.TempDir()
	source := filepath.Join(t.TempDir(), "temp")
	require.NoError(t, os.WriteFile(source, []byte("original"), 0600))
	file := incomingFile{path: source, name: "../../" + strings.Repeat("á", 300) + ".zip", messageID: 7}
	dir := "inbox/test"
	first, err := saveIncoming(workspace, dir, file)
	require.NoError(t, err)
	require.Equal(t, ".zip", filepath.Ext(first))
	same, err := saveIncoming(workspace, dir, file)
	require.NoError(t, err)
	require.Equal(t, first, same)
	require.NoError(t, os.WriteFile(filepath.Join(workspace, first), []byte("edited"), 0600))
	another, err := saveIncoming(workspace, dir, file)
	require.NoError(t, err)
	require.NotEqual(t, first, another)
	data, err := os.ReadFile(filepath.Join(workspace, first))
	require.NoError(t, err)
	require.Equal(t, "edited", string(data))
	require.Empty(t, repliedFiles(workspace, "inbox/another", 7))
	outside := t.TempDir()
	require.NoError(t, os.Symlink(outside, filepath.Join(workspace, "link")))
	_, err = saveIncoming(workspace, "link", file)
	require.Error(t, err)
}

func TestInboxTelegramFileTypes(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("sample bytes"))
	}))
	defer server.Close()
	bot, err := telego.NewBot(testToken, telego.WithAPIServer(server.URL), telego.WithAPICaller(&stubCaller{
		callFn: func(context.Context, string, *ta.RequestData) (*ta.Response, error) {
			return &ta.Response{Ok: true, Result: json.RawMessage(`{"file_id":"sample","file_path":"sample"}`)}, nil
		}}), telego.WithDiscardLogger())
	require.NoError(t, err)
	messages, ch := newMediaGroupTestChannel(0)
	ch.bot = bot
	ch.workspace = t.TempDir()
	store := media.NewFileMediaStore()
	ch.SetMediaStore(store)
	for i, tc := range []struct {
		msg telego.Message
		ext string
	}{
		{telego.Message{Photo: []telego.PhotoSize{{FileID: "id"}}}, ".jpg"},
		{telego.Message{Voice: &telego.Voice{FileID: "id"}}, ".ogg"},
		{telego.Message{Audio: &telego.Audio{FileID: "id", FileName: "track.flac"}}, ".flac"},
		{telego.Message{Video: &telego.Video{FileID: "id"}}, ".mp4"},
		{telego.Message{VideoNote: &telego.VideoNote{FileID: "id"}}, ".mp4"},
		{telego.Message{Sticker: &telego.Sticker{FileID: "id", IsAnimated: true}}, ".tgs"},
		{telego.Message{Document: &telego.Document{FileID: "id", FileName: "stuff.zip"}}, ".zip"},
	} {
		tc.msg.From = &telego.User{ID: 12}
		tc.msg.Chat = telego.Chat{ID: 12, Type: "private"}
		tc.msg.MessageID = i + 1
		require.NoError(t, ch.handleMessage(context.Background(), &tc.msg))
		msg := <-messages.InboundChan()
		require.Len(t, msg.Media, 1)
		path, err := store.Resolve(msg.Media[0])
		require.NoError(t, err)
		require.Equal(t, tc.ext, filepath.Ext(path))
		require.NoError(t, store.ReleaseAll(msg.MediaScope))
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0600), info.Mode().Perm())
	}
}
