package channels

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sipeed/picoclaw/pkg/bus"
	"github.com/sipeed/picoclaw/pkg/config"
)

func ingressCfg() config.IngressNotifyConfig {
	return config.IngressNotifyConfig{Enabled: true, Channel: "telegram", ChatID: "123456789"}
}

func startNotifier(t *testing.T, cfg config.IngressNotifyConfig, b *bus.MessageBus) *IngressNotifier {
	t.Helper()
	n := NewIngressNotifier(cfg, b)
	if n == nil {
		t.Fatal("notifier unexpectedly nil")
	}
	n.Start()
	t.Cleanup(n.Stop)
	return n
}

func recvOutbound(t *testing.T, b *bus.MessageBus) bus.OutboundMessage {
	t.Helper()
	select {
	case m := <-b.OutboundChan():
		return m
	case <-time.After(2 * time.Second):
		t.Fatal("no outbound notice")
		return bus.OutboundMessage{}
	}
}

func noOutbound(t *testing.T, b *bus.MessageBus) {
	t.Helper()
	select {
	case m := <-b.OutboundChan():
		t.Fatalf("unexpected outbound: %q", m.Content)
	case <-time.After(100 * time.Millisecond):
	}
}

func mqttInbound(content, id string) bus.InboundMessage {
	return bus.NormalizeInboundMessage(bus.InboundMessage{
		Context: bus.InboundContext{Channel: "mqtt", ChatID: "mqtt:cam1", SenderID: "cam1", MessageID: id},
		Content: content,
	})
}

func TestIngressNotifyDisabledByDefault(t *testing.T) {
	if n := NewIngressNotifier(config.IngressNotifyConfig{}, bus.NewMessageBus()); n != nil {
		t.Fatal("zero config must not create a notifier")
	}
	if config.DefaultConfig().Gateway.IngressNotify.Enabled {
		t.Fatal("default config must keep ingress notify disabled")
	}
	enabledNoChat := config.IngressNotifyConfig{Enabled: true}
	if NewIngressNotifier(enabledNoChat, bus.NewMessageBus()) != nil {
		t.Fatal("enabled without chat_id must not create a notifier")
	}
	var nilNotifier *IngressNotifier
	nilNotifier.Notify("mqtt", mqttInbound("x", "1")) // must not panic
	nilNotifier.Start()
	nilNotifier.Stop()

	// A channel without any hook installed publishes only the inbound message.
	b := bus.NewMessageBus()
	c := NewBaseChannel("mqtt", nil, b, nil)
	if err := c.HandleInboundContext(context.Background(), "mqtt:cam1", "hola", nil,
		bus.InboundContext{SenderID: "cam1"}); err != nil {
		t.Fatal(err)
	}
	noOutbound(t, b)
}

func TestIngressNotifyAuthorizationFiltering(t *testing.T) {
	b := bus.NewMessageBus()
	n := startNotifier(t, ingressCfg(), b)
	c := NewBaseChannel("mqtt", nil, b, []string{"allowed"})
	c.SetIngressHook(func(msg bus.InboundMessage) { n.Notify("mqtt", msg) })

	_ = c.HandleInboundContext(context.Background(), "mqtt:x", "intruso", nil,
		bus.InboundContext{SenderID: "denied", MessageID: "1"})
	noOutbound(t, b)

	_ = c.HandleInboundContext(context.Background(), "mqtt:x", "legítimo", nil,
		bus.InboundContext{SenderID: "allowed", MessageID: "2"})
	got := recvOutbound(t, b)
	if !strings.Contains(got.Content, "legítimo") || strings.Contains(got.Content, "intruso") {
		t.Fatalf("unexpected notice: %q", got.Content)
	}
}

func TestIngressNotifyMQTTNoticeOnceAndRoutingPreserved(t *testing.T) {
	b := bus.NewMessageBus()
	n := startNotifier(t, ingressCfg(), b)
	c := NewBaseChannel("mqtt", nil, b, nil)
	c.SetIngressHook(func(msg bus.InboundMessage) { n.Notify("mqtt", msg) })

	deliver := func() {
		_ = c.HandleInboundContext(context.Background(), "mqtt:cam1", "puerta abierta", nil,
			bus.InboundContext{Channel: "mqtt", ChatID: "mqtt:cam1", ChatType: "direct", SenderID: "cam1"})
	}
	deliver()
	deliver() // redelivery of identical payload inside the dedup window

	notice := recvOutbound(t, b)
	noOutbound(t, b)

	if notice.Channel != "telegram" || notice.ChatID != "123456789" ||
		notice.Context.Channel != "telegram" || notice.Context.ChatID != "123456789" {
		t.Fatalf("notice not addressed to Alejandro: %+v", notice)
	}
	for _, want := range []string{"Mensaje externo recibido", "Canal: mqtt", "Chat: mqtt:cam1", "Remitente: cam1", "Mensaje: puerta abierta"} {
		if !strings.Contains(notice.Content, want) {
			t.Errorf("notice %q missing %q", notice.Content, want)
		}
	}
	if !IsIngressNotice(notice) || notice.Context.Raw[RawPlainText] != "true" {
		t.Fatalf("notice not marked plain ingress notice: %+v", notice.Context.Raw)
	}
	if st := n.Stats(); st.Deduplicated != 1 {
		t.Fatalf("dedup count = %d, want 1", st.Deduplicated)
	}

	// Both deliveries must still reach the agent unchanged, routed to the source.
	for i := 0; i < 2; i++ {
		select {
		case in := <-b.InboundChan():
			if in.Channel != "mqtt" || in.ChatID != "mqtt:cam1" || in.Content != "puerta abierta" {
				t.Fatalf("inbound routing/content altered: %+v", in)
			}
		default:
			t.Fatalf("inbound %d missing", i)
		}
	}
}

func TestIngressNotifyDedupByMessageIDAndWindow(t *testing.T) {
	b := bus.NewMessageBus()
	n := startNotifier(t, ingressCfg(), b)
	now := time.Now()
	n.now = func() time.Time { return now }

	n.Notify("mqtt", mqttInbound("a", "m1"))
	n.Notify("mqtt", mqttInbound("a edited", "m1")) // same platform message ID
	n.Notify("mqtt", mqttInbound("a", "m2"))        // different message
	recvOutbound(t, b)
	recvOutbound(t, b)
	noOutbound(t, b)

	now = now.Add(61 * time.Second)
	n.Notify("mqtt", mqttInbound("a", "m1")) // window elapsed
	recvOutbound(t, b)

	cfg := ingressCfg()
	cfg.DedupSeconds = -1
	b2 := bus.NewMessageBus()
	n2 := startNotifier(t, cfg, b2)
	n2.Notify("mqtt", mqttInbound("a", "m1"))
	n2.Notify("mqtt", mqttInbound("a", "m1"))
	recvOutbound(t, b2)
	recvOutbound(t, b2)
}

func TestIngressNotifyDedupTableBounded(t *testing.T) {
	n := NewIngressNotifier(ingressCfg(), bus.NewMessageBus())
	for i := 0; i < ingressNotifyMaxDedupKeys*2; i++ {
		n.isDuplicate(mqttInbound("x", strings.Repeat("i", 1)+string(rune('a'+i%26))+time.Duration(i).String()))
	}
	if len(n.dedup) > ingressNotifyMaxDedupKeys || len(n.dedupFIFO) != len(n.dedup) {
		t.Fatalf("dedup table unbounded/inconsistent: map=%d fifo=%d", len(n.dedup), len(n.dedupFIFO))
	}
}

func TestIngressNotifyTelegramAndSyntheticNeverNotify(t *testing.T) {
	b := bus.NewMessageBus()
	n := startNotifier(t, ingressCfg(), b)

	cases := []struct {
		name        string
		channelType string
		msg         bus.InboundMessage
	}{
		{"telegram type", "telegram", mqttInbound("hola", "1")},
		{"telegram renamed channel", "telegram", bus.NormalizeInboundMessage(bus.InboundMessage{
			Context: bus.InboundContext{Channel: "mi_bot", ChatID: "1", SenderID: "2"}, Content: "hola",
		})},
		{"telegram platform sender", "other", bus.NormalizeInboundMessage(bus.InboundMessage{
			Context: bus.InboundContext{Channel: "x", ChatID: "1", SenderID: "2"},
			Sender:  bus.SenderInfo{Platform: "telegram"}, Content: "hola",
		})},
		{"target channel name", "mqtt", bus.NormalizeInboundMessage(bus.InboundMessage{
			Context: bus.InboundContext{Channel: "telegram", ChatID: "1", SenderID: "2"}, Content: "hola",
		})},
		{"system", "system", bus.NormalizeInboundMessage(bus.InboundMessage{
			Context: bus.InboundContext{Channel: "system", ChatID: "mqtt:1", SenderID: "async:x"}, Content: "hola",
		})},
		{"subagent", "subagent", bus.NormalizeInboundMessage(bus.InboundMessage{
			Context: bus.InboundContext{Channel: "subagent", ChatID: "1", SenderID: "s"}, Content: "hola",
		})},
		{"cli", "cli", bus.NormalizeInboundMessage(bus.InboundMessage{
			Context: bus.InboundContext{Channel: "cli", ChatID: "1", SenderID: "u"}, Content: "hola",
		})},
		{"empty channel", "", bus.InboundMessage{Content: "hola"}},
	}
	for _, tc := range cases {
		n.Notify(tc.channelType, tc.msg)
	}
	noOutbound(t, b)
	if st := n.Stats(); st.Excluded != uint64(len(cases)) {
		t.Fatalf("excluded = %d, want %d", st.Excluded, len(cases))
	}

	cfg := ingressCfg()
	cfg.ExcludeChannels = []string{" MQTT "}
	b2 := bus.NewMessageBus()
	n2 := startNotifier(t, cfg, b2)
	n2.Notify("mqtt", mqttInbound("hola", "1"))
	noOutbound(t, b2)
}

func TestIngressNotifyNoEchoThroughManager(t *testing.T) {
	// A Telegram-type channel wired through the Manager hook must not notify,
	// while an mqtt-type channel does, once.
	b := bus.NewMessageBus()
	m := newTestManager()
	m.bus = b
	n := startNotifier(t, ingressCfg(), b)
	m.SetIngressNotifier(n)

	wire := func(name, typeName string) *BaseChannel {
		c := NewBaseChannel(name, nil, b, nil)
		c.SetIngressHook(func(msg bus.InboundMessage) { m.ingressNotifier.Load().Notify(typeName, msg) })
		return c
	}
	tg := wire("telegram", "telegram")
	_ = tg.HandleInboundContext(context.Background(), "123456789", "gracias", nil,
		bus.InboundContext{SenderID: "123456789", MessageID: "9"})
	noOutbound(t, b)

	mq := wire("mqtt", "mqtt")
	_ = mq.HandleInboundContext(context.Background(), "mqtt:cam1", "hola", nil,
		bus.InboundContext{SenderID: "cam1"})
	recvOutbound(t, b)
	noOutbound(t, b)

	m.SetIngressNotifier(nil)
	_ = mq.HandleInboundContext(context.Background(), "mqtt:cam1", "otra", nil,
		bus.InboundContext{SenderID: "cam1"})
	noOutbound(t, b)
}

func TestIngressNotifyMediaPreview(t *testing.T) {
	b := bus.NewMessageBus()
	n := startNotifier(t, ingressCfg(), b)

	msg := mqttInbound("", "1")
	msg.Media = []string{"media://a", "media://b"}
	n.Notify("mqtt", msg)
	got := recvOutbound(t, b).Content
	if !strings.Contains(got, "Mensaje: (solo multimedia, 2 adjunto(s))") {
		t.Fatalf("media-only notice: %q", got)
	}

	msg = mqttInbound("mira esto", "2")
	msg.Media = []string{"media://a"}
	n.Notify("mqtt", msg)
	got = recvOutbound(t, b).Content
	if !strings.Contains(got, "Mensaje: mira esto\nAdjuntos: 1") {
		t.Fatalf("text+media notice: %q", got)
	}
}

func TestIngressNotifyFormatIsBoundedPlainText(t *testing.T) {
	cfg := ingressCfg()
	cfg.PreviewRunes = 20
	n := NewIngressNotifier(cfg, bus.NewMessageBus())

	hostile := "*negrita* _x_ `code` [l](http://e.x) <b>h</b> @alejandro @everyone\n\n/start\u202eabc\u200bdef\x00\x07"
	msg := mqttInbound(hostile, "1")
	msg.Sender = bus.SenderInfo{DisplayName: "@Eve\nHTML", CanonicalID: "mqtt:eve"}
	text := n.format(msg)

	if strings.ContainsAny(text, "@\u202e\u200b\x00\x07") {
		t.Fatalf("unsafe characters survived: %q", text)
	}
	preview := text[strings.Index(text, "Mensaje: ")+len("Mensaje: "):]
	if r := []rune(preview); len(r) > 20 || !strings.HasSuffix(preview, "…") {
		t.Fatalf("preview not bounded to 20 runes with ellipsis: %q (%d)", preview, len(r))
	}
	if strings.Count(text, "\n") != 4 {
		t.Fatalf("user content injected extra lines: %q", text)
	}
	if !strings.Contains(text, "Remitente: ＠Eve HTML (mqtt:eve)") {
		t.Fatalf("sender not sanitized: %q", text)
	}

	long := mqttInbound(strings.Repeat("ñ", 10000), "2")
	long.ChatID = strings.Repeat("c", 500)
	if l := len([]rune(n.format(long))); l > 400 {
		t.Fatalf("notice too long: %d", l)
	}
}

func TestSanitizeNoticeTextLimits(t *testing.T) {
	for _, tc := range []struct {
		in    string
		limit int
		want  string
	}{
		{"  hola   mundo \n", 50, "hola mundo"},
		{"abcdef", 6, "abcdef"},
		{"abcdefg", 6, "abcde…"},
		{"a b c d e f g", 5, "a b…"},
		{"", 5, ""},
		{"a@b", 5, "a＠b"},
	} {
		if got := sanitizeNoticeText(tc.in, tc.limit); got != tc.want {
			t.Errorf("sanitize(%q,%d) = %q, want %q", tc.in, tc.limit, got, tc.want)
		}
	}
}

func TestIngressNotifyFailureIsNonBlockingAndCounted(t *testing.T) {
	b := bus.NewMessageBus()
	// Saturate outbound so publishing must time out; nobody drains it.
	for i := 0; i < cap(b.OutboundChan()); i++ {
		if err := b.PublishOutbound(context.Background(), bus.OutboundMessage{
			Context: bus.NewOutboundContext("x", "y", ""), Content: "fill",
		}); err != nil {
			t.Fatal(err)
		}
	}
	cfg := ingressCfg()
	cfg.QueueSize = 2
	n := NewIngressNotifier(cfg, b)
	n.publishTimeout = 30 * time.Millisecond
	n.Start()
	t.Cleanup(n.Stop)

	c := NewBaseChannel("mqtt", nil, b, nil)
	c.SetIngressHook(func(msg bus.InboundMessage) { n.Notify("mqtt", msg) })

	start := time.Now()
	for i := 0; i < 20; i++ {
		if err := c.HandleInboundContext(context.Background(), "mqtt:c", "m", nil,
			bus.InboundContext{SenderID: "c", MessageID: string(rune('A' + i))}); err != nil {
			t.Fatalf("inbound must not fail because notices fail: %v", err)
		}
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("ingress path blocked for %s", d)
	}
	deadline := time.Now().Add(2 * time.Second)
	for n.Stats().Failed == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	st := n.Stats()
	if st.Failed == 0 || st.DroppedQueue == 0 {
		t.Fatalf("expected failures and queue drops, got %+v", st)
	}
	if got := len(b.InboundChan()); got != 20 {
		t.Fatalf("inbound published = %d, want 20", got)
	}
}

func TestIngressNotifyPanickingHookDoesNotLoseInbound(t *testing.T) {
	b := bus.NewMessageBus()
	c := NewBaseChannel("mqtt", nil, b, nil)
	c.SetIngressHook(func(bus.InboundMessage) { panic("boom") })
	if err := c.HandleInboundContext(context.Background(), "c", "hola", nil,
		bus.InboundContext{SenderID: "s"}); err != nil {
		t.Fatal(err)
	}
	if len(b.InboundChan()) != 1 {
		t.Fatal("inbound lost after hook panic")
	}
}

func TestIngressNoticeBypassesPreSend(t *testing.T) {
	// A notice to a chat with an active placeholder/stream must neither consume
	// the placeholder nor be suppressed.
	m := newTestManager()
	ch := &mockChannel{}
	notice := bus.OutboundMessage{
		Channel: "telegram", ChatID: "123456789",
		Context: bus.NewOutboundContext("telegram", "123456789", ""),
		Content: "Mensaje externo recibido",
	}
	notice.Context.Raw = map[string]string{"message_kind": MessageKindIngressNotice, RawPlainText: "true"}

	m.RecordPlaceholder("telegram", "123456789", "ph-1")
	m.streamActive.Store(streamSuppressionKey("telegram", "123456789", ""), true)

	ids, handled := m.preSend(context.Background(), "telegram", notice, ch)
	if handled || ids != nil {
		t.Fatal("preSend must leave ingress notices to the channel Send")
	}
	if ch.editedMessages != 0 {
		t.Fatal("notice edited a user placeholder")
	}
	if _, ok := m.placeholders.Load("telegram:123456789"); !ok {
		t.Fatal("notice consumed the placeholder")
	}
	if _, ok := m.streamActive.Load(streamSuppressionKey("telegram", "123456789", "")); !ok {
		t.Fatal("notice cleared stream state")
	}
}

func TestIngressNotifyConcurrentNotifyAndStop(t *testing.T) {
	b := bus.NewMessageBus()
	cfg := ingressCfg()
	cfg.QueueSize = 8
	n := NewIngressNotifier(cfg, b)
	n.Start()

	var drain sync.WaitGroup
	drain.Add(1)
	stopDrain := make(chan struct{})
	go func() {
		defer drain.Done()
		for {
			select {
			case <-b.OutboundChan():
			case <-stopDrain:
				return
			}
		}
	}()

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				n.Notify("mqtt", mqttInbound("c", string(rune('a'+g))+time.Duration(i).String()))
				_ = n.Stats()
			}
		}(g)
	}
	wg.Add(1)
	go func() { defer wg.Done(); time.Sleep(5 * time.Millisecond); n.Stop() }()
	wg.Wait()
	n.Stop() // idempotent
	n.Notify("mqtt", mqttInbound("late", "late"))
	close(stopDrain)
	drain.Wait()
}

func TestSetIngressHookNilRemoves(t *testing.T) {
	b := bus.NewMessageBus()
	c := NewBaseChannel("mqtt", nil, b, nil)
	calls := 0
	c.SetIngressHook(func(bus.InboundMessage) { calls++ })
	c.SetIngressHook(nil)
	_ = c.HandleInboundContext(context.Background(), "c", "x", nil, bus.InboundContext{SenderID: "s"})
	if calls != 0 {
		t.Fatal("removed hook still called")
	}
}

// Exercises the real Manager.initChannel wiring: the hook is installed on each
// created channel with that channel's *type* bound, so a Telegram-type channel
// registered under another name still never notifies.
func TestIngressNotifyInitChannelBindsChannelType(t *testing.T) {
	register := func(typeName string) {
		RegisterFactory(typeName, func(name, _ string, _ *config.Config, b *bus.MessageBus) (Channel, error) {
			return &mockChannel{BaseChannel: *NewBaseChannel(name, nil, b, nil)}, nil
		})
		t.Cleanup(func() {
			factoriesMu.Lock()
			delete(factories, typeName)
			factoriesMu.Unlock()
		})
	}
	register("telegram")
	register("ingresstest")

	b := bus.NewMessageBus()
	m := newTestManager()
	m.bus = b
	m.config = &config.Config{}
	m.SetIngressNotifier(startNotifier(t, ingressCfg(), b))

	m.initChannel("telegram", "my_bot")      // telegram type, renamed
	m.initChannel("ingresstest", "external") // any other type
	feed := func(name, text string) {
		ch, ok := m.GetChannel(name)
		if !ok {
			t.Fatalf("channel %s not created", name)
		}
		bc := &ch.(*mockChannel).BaseChannel
		_ = bc.HandleInboundContext(context.Background(), "chat-1", text, nil,
			bus.InboundContext{SenderID: "u1", MessageID: text})
	}

	feed("my_bot", "hola desde telegram")
	noOutbound(t, b)

	feed("external", "hola externo")
	got := recvOutbound(t, b)
	if !strings.Contains(got.Content, "Canal: external") || !strings.Contains(got.Content, "hola externo") {
		t.Fatalf("unexpected notice: %q", got.Content)
	}
	noOutbound(t, b)
}
