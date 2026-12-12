package paperless

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/sipeed/picoclaw/pkg/bus"
	"github.com/sipeed/picoclaw/pkg/routing"
)

const archiveSocket = "/run/picoclaw-paperless.sock"

func ArchiveAvailable() bool {
	info, err := os.Stat(archiveSocket)
	return err == nil && info.Mode()&os.ModeSocket != 0
}

type ArchiveParams struct {
	DocumentID int    `json:"document_id,omitempty"`
	Query      string `json:"query,omitempty"`
	Name       string `json:"name,omitempty"`
	Offset     int    `json:"offset,omitempty"`
}

type archiveProof struct {
	ID     int    `json:"id"`
	SHA256 string `json:"sha256"`
}

// A document number alone is never proof of access. In particular, a
// duplicate response can reference another user's document.
func (s *Service) archiveProofs(origin bus.InboundContext, id int) []archiveProof {
	s.mu.Lock()
	defer s.mu.Unlock()
	seen := map[int]bool{}
	var proofs []archiveProof
	for _, b := range s.batches {
		c := b.Context
		if c.Channel != origin.Channel || c.ChatID != origin.ChatID || c.SenderID != origin.SenderID || c.ChatType != origin.ChatType || c.TopicID != origin.TopicID || routing.NormalizeAccountID(c.Account) != routing.NormalizeAccountID(origin.Account) {
			continue
		}
		for _, it := range b.Items {
			j := s.jobs[it.JobID]
			if j.Status != "success" || j.DocumentID <= 0 || !validID(j.ID) || (id != 0 && id != j.DocumentID) || seen[j.DocumentID] {
				continue
			}
			seen[j.DocumentID] = true
			proofs = append(proofs, archiveProof{j.DocumentID, j.ID})
		}
	}
	sort.Slice(proofs, func(i, j int) bool { return proofs[i].ID > proofs[j].ID })
	return proofs
}

func (s *Service) TelegramArchive(ctx context.Context, origin bus.InboundContext, action string, p ArchiveParams) (string, error) {
	return s.telegramArchive(ctx, origin, action, p, archiveSocket)
}

func (s *Service) telegramArchive(ctx context.Context, origin bus.InboundContext, action string, p ArchiveParams, socket string) (string, error) {
	if origin.Channel != "telegram" || origin.ChatID == "" || origin.SenderID != origin.ChatID || origin.ChatType != "direct" {
		return "", errors.New("Paperless archive access requires a private Telegram chat")
	}
	if action != "search" && p.DocumentID <= 0 {
		return "", errors.New("document_id is required")
	}
	switch action {
	case "search":
		if p.DocumentID != 0 || len(p.Query) > 512 {
			return "", errors.New("search accepts a short text query")
		}
	case "retrieve":
		if p.Offset < 0 {
			return "", errors.New("invalid text offset")
		}
	case "tag", "classify":
		p.Name = strings.TrimSpace(p.Name)
		if p.Name == "" || utf8.RuneCountInString(p.Name) > 64 || strings.IndexFunc(p.Name, unicode.IsControl) >= 0 {
			return "", errors.New("provide a single short label")
		}
	default:
		return "", errors.New("unknown archive action")
	}
	proofs := s.archiveProofs(origin, p.DocumentID)
	if len(proofs) == 0 {
		if action == "search" {
			return "[]", nil
		}
		return "", errors.New("no verified document for this chat")
	}
	if len(proofs) > 1000 {
		proofs = proofs[:1000]
	}
	scope := sha256.Sum256([]byte(routing.NormalizeAccountID(origin.Account) + "\x00" + origin.ChatID))
	msg := struct {
		Scope  string         `json:"scope"`
		Action string         `json:"action"`
		Proofs []archiveProof `json:"proofs"`
		Params ArchiveParams  `json:"params"`
	}{hex.EncodeToString(scope[:]), action, proofs, p}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	conn, err := new(net.Dialer).DialContext(ctx, "unix", socket)
	if err != nil {
		return "", errors.New("Paperless archive helper unavailable")
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	if err = json.NewEncoder(conn).Encode(msg); err != nil {
		return "", errors.New("could not request Paperless operation")
	}
	var reply struct {
		Documents []struct {
			ID    int      `json:"id"`
			URL   string   `json:"url"`
			Title string   `json:"title"`
			Type  string   `json:"type"`
			Tags  []string `json:"tags"`
			Text  string   `json:"text,omitempty"`
			Next  int      `json:"next_offset,omitempty"`
		} `json:"documents"`
	}
	if json.NewDecoder(io.LimitReader(conn, 256<<10)).Decode(&reply) != nil || reply.Documents == nil || (action != "search" && len(reply.Documents) != 1) {
		return "", errors.New("Paperless could not verify the operation. Check document status before retrying")
	}
	for i, doc := range reply.Documents {
		found := false
		for _, proof := range proofs {
			if proof.ID == doc.ID {
				found = true
				break
			}
		}
		if !found {
			return "", errors.New("unexpected Paperless result")
		}
		reply.Documents[i].URL = strings.TrimRight(s.cfg.PublicURL, "/") + "/documents/" + strconv.Itoa(doc.ID) + "/details"
	}
	data, err := json.Marshal(reply.Documents)
	return string(data), err
}
