package paperless

import (
	"context"
	"encoding/json"
	"net"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sipeed/picoclaw/pkg/bus"
)

func TestPaperlessArchiveScope(t *testing.T) {
	origin := bus.InboundContext{Channel: "telegram", ChatID: "123", SenderID: "123", ChatType: "direct"}
	jobID := strings.Repeat("a", 64)
	duplicate := strings.Repeat("b", 64)
	s := &Service{jobs: map[string]Job{jobID: {ID: jobID, Status: "success", DocumentID: 44}, duplicate: {ID: duplicate, Status: "duplicate", DocumentID: 45}}, batches: map[string]batch{"one": {Context: origin, Items: []item{{JobID: jobID}, {JobID: duplicate}, {JobID: jobID}}}}}
	for _, key := range []string{"channel", "account", "chat", "sender", "type", "topic", "duplicate", "unknown"} {
		o := origin
		id := 44
		switch key {
		case "channel":
			o.Channel = "web"
		case "account":
			o.Account = "other"
		case "chat":
			o.ChatID, o.SenderID = "678", "678"
		case "sender":
			o.SenderID = "678"
		case "type":
			o.ChatType = "group"
		case "topic":
			o.TopicID = "1"
		case "duplicate":
			id = 45
		case "unknown":
			id = 46
		}
		if got := s.archiveProofs(o, id); len(got) != 0 {
			t.Fatal(key, got)
		}
	}
	for _, action := range []string{"search", "retrieve", "classify", "tag"} {
		t.Run(action, func(t *testing.T) {
			socket := filepath.Join(t.TempDir(), "test.sock")
			l, err := net.Listen("unix", socket)
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			go func() {
				c, err := l.Accept()
				if err != nil {
					return
				}
				defer c.Close()
				var r struct {
					Action string
					Proofs []archiveProof
					Params ArchiveParams
				}
				if json.NewDecoder(c).Decode(&r) != nil || r.Action != action || len(r.Proofs) != 1 || r.Proofs[0].ID != 44 || r.Proofs[0].SHA256 != jobID {
					return
				}
				_, _ = c.Write([]byte(`{"documents":[{"id":44,"title":"fixture","text":"test"}]}`))
			}()
			p := ArchiveParams{DocumentID: 44, Name: "Receipt"}
			if action == "search" {
				p = ArchiveParams{Query: "fixture"}
			}
			data, err := s.telegramArchive(context.Background(), origin, action, p, socket)
			if err != nil || !strings.Contains(data, "/documents/44/details") {
				t.Fatal(data, err)
			}
		})
	}
}
