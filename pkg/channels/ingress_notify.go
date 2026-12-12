package channels

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/sipeed/picoclaw/pkg/bus"
	"github.com/sipeed/picoclaw/pkg/config"
	"github.com/sipeed/picoclaw/pkg/constants"
	"github.com/sipeed/picoclaw/pkg/logger"
)

const (
	// MessageKindIngressNotice marks outbound messages produced by IngressNotifier.
	// Channels must send them as plain text without touching placeholders,
	// typing indicators, streams or tool-feedback state.
	MessageKindIngressNotice = "ingress_notice"

	// RawPlainText marks an outbound message whose content must not be
	// interpreted as markdown/HTML or produce mentions.
	RawPlainText = "plain_text"

	ingressNotifyPublishTimeout = 5 * time.Second
	ingressNotifyFieldRunes     = 64
	ingressNotifyMaxDedupKeys   = 1024
	ingressNotifyTelegramType   = "telegram"
)

// IsIngressNotice reports whether msg was produced by IngressNotifier.
func IsIngressNotice(msg bus.OutboundMessage) bool {
	if len(msg.Context.Raw) == 0 {
		return false
	}
	return msg.Context.Raw["message_kind"] == MessageKindIngressNotice
}

// IngressNotifyStats are cumulative counters for an IngressNotifier.
type IngressNotifyStats struct {
	Sent          uint64
	Failed        uint64
	DroppedQueue  uint64
	Deduplicated  uint64
	Excluded      uint64
	QueueCapacity int
}

// IngressNotifier emits a deterministic Spanish notice on the outbound bus for
// each authorized inbound message from an external, non-Telegram channel.
//
// It is independent of the agent/LLM: Notify only enqueues (never blocks) and a
// single worker publishes to the bus with a bounded timeout.
type IngressNotifier struct {
	cfg config.IngressNotifyConfig
	bus *bus.MessageBus

	queue    chan bus.OutboundMessage
	done     chan struct{}
	wg       sync.WaitGroup
	stopOnce sync.Once
	started  atomic.Bool
	stopped  atomic.Bool

	excluded map[string]struct{}

	publishTimeout time.Duration

	dedupMu   sync.Mutex
	dedup     map[string]time.Time
	dedupFIFO []string
	now       func() time.Time

	sent, failed, dropped, deduped, excludedN atomic.Uint64
}

// NewIngressNotifier returns nil when the feature is disabled or the config is
// unusable (missing chat_id).
func NewIngressNotifier(cfg config.IngressNotifyConfig, b *bus.MessageBus) *IngressNotifier {
	if !cfg.Enabled || b == nil {
		return nil
	}
	cfg = cfg.Normalized()
	if cfg.ChatID == "" {
		logger.WarnC("channels", "gateway.ingress_notify enabled without chat_id; notifier disabled")
		return nil
	}
	n := &IngressNotifier{
		cfg:      cfg,
		bus:      b,
		queue:    make(chan bus.OutboundMessage, cfg.QueueSize),
		done:     make(chan struct{}),
		excluded: map[string]struct{}{},
		dedup:    map[string]time.Time{},
		now:      time.Now,

		publishTimeout: ingressNotifyPublishTimeout,
	}
	n.excluded[ingressNotifyTelegramType] = struct{}{}
	n.excluded[strings.ToLower(cfg.Channel)] = struct{}{}
	for _, name := range cfg.ExcludeChannels {
		if name = strings.ToLower(strings.TrimSpace(name)); name != "" {
			n.excluded[name] = struct{}{}
		}
	}
	return n
}

// Start launches the publishing worker. Safe to call once.
func (n *IngressNotifier) Start() {
	if n == nil || !n.started.CompareAndSwap(false, true) {
		return
	}
	n.wg.Add(1)
	go n.run()
}

// Stop stops the worker; pending notices are discarded. Notify becomes a no-op.
func (n *IngressNotifier) Stop() {
	if n == nil {
		return
	}
	n.stopOnce.Do(func() {
		n.stopped.Store(true)
		close(n.done)
	})
	n.wg.Wait()
}

// Stats returns a snapshot of the counters.
func (n *IngressNotifier) Stats() IngressNotifyStats {
	if n == nil {
		return IngressNotifyStats{}
	}
	return IngressNotifyStats{
		Sent:          n.sent.Load(),
		Failed:        n.failed.Load(),
		DroppedQueue:  n.dropped.Load(),
		Deduplicated:  n.deduped.Load(),
		Excluded:      n.excludedN.Load(),
		QueueCapacity: cap(n.queue),
	}
}

func (n *IngressNotifier) run() {
	defer n.wg.Done()
	for {
		select {
		case <-n.done:
			return
		case msg := <-n.queue:
			ctx, cancel := context.WithTimeout(context.Background(), n.publishTimeout)
			err := n.bus.PublishOutbound(ctx, msg)
			cancel()
			if err != nil {
				n.failed.Add(1)
				logger.WarnCF("channels", "Ingress notice not delivered", map[string]any{"error": err.Error()})
				continue
			}
			n.sent.Add(1)
		}
	}
}

// Notify enqueues a notice for msg received by a channel of the given type.
// It never blocks and never returns an error: failures are counted and logged
// without message content.
func (n *IngressNotifier) Notify(channelType string, msg bus.InboundMessage) {
	if n == nil || n.stopped.Load() {
		return
	}
	if !n.eligible(channelType, msg) {
		n.excludedN.Add(1)
		return
	}
	if n.isDuplicate(msg) {
		n.deduped.Add(1)
		return
	}
	out := bus.OutboundMessage{
		Channel: n.cfg.Channel,
		ChatID:  n.cfg.ChatID,
		Context: bus.NewOutboundContext(n.cfg.Channel, n.cfg.ChatID, ""),
		Content: n.format(msg),
	}
	out.Context.Raw = map[string]string{
		"message_kind": MessageKindIngressNotice,
		RawPlainText:   "true",
	}
	select {
	case n.queue <- out:
	default:
		// Log the first drop and then every 100th so a flood cannot flood the log.
		if total := n.dropped.Add(1); total == 1 || total%100 == 0 {
			logger.WarnCF("channels", "Ingress notice dropped: queue full", map[string]any{
				"queue_capacity": cap(n.queue),
				"dropped_total":  total,
			})
		}
	}
}

func (n *IngressNotifier) eligible(channelType string, msg bus.InboundMessage) bool {
	channel := strings.ToLower(strings.TrimSpace(msg.Channel))
	if channel == "" || constants.IsInternalChannel(channel) {
		return false
	}
	if _, ok := n.excluded[channel]; ok {
		return false
	}
	if _, ok := n.excluded[strings.ToLower(strings.TrimSpace(channelType))]; ok {
		return false
	}
	if strings.EqualFold(msg.Sender.Platform, ingressNotifyTelegramType) {
		return false
	}
	return true
}

// isDuplicate records msg and reports whether the same message was already
// notified within the dedup window. Keyed by channel+chat+message ID when the
// platform provides one, otherwise by channel+chat+sender+content+media.
func (n *IngressNotifier) isDuplicate(msg bus.InboundMessage) bool {
	if n.cfg.DedupSeconds < 0 {
		return false
	}
	window := time.Duration(n.cfg.DedupSeconds) * time.Second
	h := sha256.New()
	if msg.MessageID != "" {
		fmt.Fprintf(h, "id\x00%s\x00%s\x00%s", msg.Channel, msg.ChatID, msg.MessageID)
	} else {
		fmt.Fprintf(h, "content\x00%s\x00%s\x00%s\x00%s", msg.Channel, msg.ChatID, msg.SenderID, msg.Content)
		for _, m := range msg.Media {
			fmt.Fprintf(h, "\x00%s", m)
		}
	}
	key := hex.EncodeToString(h.Sum(nil))

	now := n.now()
	n.dedupMu.Lock()
	defer n.dedupMu.Unlock()
	if seen, ok := n.dedup[key]; ok {
		if now.Sub(seen) < window {
			return true
		}
		// Expired but not yet pruned: forget it so the FIFO stays in age order.
		delete(n.dedup, key)
		for i, k := range n.dedupFIFO {
			if k == key {
				n.dedupFIFO = append(n.dedupFIFO[:i], n.dedupFIFO[i+1:]...)
				break
			}
		}
	}
	// Prune expired entries from the front (insertion order == age order) and
	// evict the oldest when the table is full.
	for len(n.dedupFIFO) > 0 {
		oldest := n.dedupFIFO[0]
		if now.Sub(n.dedup[oldest]) < window && len(n.dedupFIFO) < ingressNotifyMaxDedupKeys {
			break
		}
		delete(n.dedup, oldest)
		n.dedupFIFO = n.dedupFIFO[1:]
	}
	n.dedupFIFO = append(n.dedupFIFO, key)
	n.dedup[key] = now
	return false
}

func (n *IngressNotifier) format(msg bus.InboundMessage) string {
	sender := msg.Sender.DisplayName
	id := firstNonEmpty(msg.Sender.CanonicalID, msg.SenderID)
	switch {
	case sender == "":
		sender = firstNonEmpty(msg.Sender.Username, id)
	case id != "":
		sender += " (" + id + ")"
	}

	var b strings.Builder
	b.WriteString("Mensaje externo recibido\n")
	b.WriteString("Canal: " + sanitizeNoticeText(msg.Channel, ingressNotifyFieldRunes) + "\n")
	b.WriteString("Chat: " + sanitizeNoticeText(msg.ChatID, ingressNotifyFieldRunes) + "\n")
	b.WriteString("Remitente: " + sanitizeNoticeText(sender, ingressNotifyFieldRunes) + "\n")

	preview := sanitizeNoticeText(msg.Content, n.cfg.PreviewRunes)
	switch {
	case preview != "" && len(msg.Media) > 0:
		fmt.Fprintf(&b, "Mensaje: %s\nAdjuntos: %d", preview, len(msg.Media))
	case preview != "":
		b.WriteString("Mensaje: " + preview)
	case len(msg.Media) > 0:
		fmt.Fprintf(&b, "Mensaje: (solo multimedia, %d adjunto(s))", len(msg.Media))
	default:
		b.WriteString("Mensaje: (vacío)")
	}
	return b.String()
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v = strings.TrimSpace(v); v != "" {
			return v
		}
	}
	return ""
}

// sanitizeNoticeText flattens s to a single bounded line of plain text:
// control and invisible/bidi formatting characters become spaces, whitespace
// is collapsed, and "@" is replaced by a fullwidth "＠" so Telegram cannot turn
// it into a mention. The result is at most limit runes, ending in "…" when cut.
func sanitizeNoticeText(s string, limit int) string {
	var b strings.Builder
	pendingSpace := false
	runes := 0
	truncated := false
	for _, r := range s {
		switch {
		case r == '@':
			r = '＠'
		case unicode.IsSpace(r) || unicode.IsControl(r) || unicode.Is(unicode.Cf, r) ||
			unicode.Is(unicode.Zl, r) || unicode.Is(unicode.Zp, r):
			pendingSpace = b.Len() > 0
			continue
		}
		extra := 0
		if pendingSpace {
			extra = 1
		}
		if runes+extra+1 > limit {
			truncated = true
			break
		}
		if pendingSpace {
			b.WriteByte(' ')
			runes++
			pendingSpace = false
		}
		b.WriteRune(r)
		runes++
	}
	out := b.String()
	if truncated {
		rs := []rune(out)
		if len(rs) >= limit && limit > 0 {
			rs = rs[:limit-1]
		}
		out = strings.TrimRight(string(rs), " ") + "…"
	}
	return out
}
