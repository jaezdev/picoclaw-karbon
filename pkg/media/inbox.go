package media

import (
	"crypto/sha256"
	"fmt"
	"path/filepath"
)

// TelegramInbox separates chats, topics and senders without putting their
// identifiers in filenames. The channel includes the forum topic in chatID.
func TelegramInbox(channel, chatID, senderID string) string {
	scope := sha256.Sum256([]byte(channel + "\x00" + chatID + "\x00" + senderID))
	return filepath.Join("inbox", fmt.Sprintf("telegram-%x", scope[:10]))
}
