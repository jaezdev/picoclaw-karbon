package telegram

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"unicode"

	"github.com/google/uuid"
	"github.com/sipeed/picoclaw/pkg/utils"
)

type incomingFile struct {
	path      string
	name      string
	messageID int
}

func inboxName(name string) string {
	name = strings.Map(func(r rune) rune {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || strings.ContainsRune("._-", r) {
			return r
		}
		return '_'
	}, utils.SanitizeFilename(strings.ReplaceAll(name, "\\", "/")))
	name = strings.TrimLeft(name, ".")
	if name == "" {
		return "attachment"
	}
	if len(name) <= 180 {
		return name
	}
	ext := filepath.Ext(name)
	if len(ext) > 32 {
		ext = ""
	}
	var short strings.Builder
	for _, r := range name {
		if short.Len() >= 140 {
			break
		}
		short.WriteRune(r)
	}
	return short.String() + ext
}

// Publish only complete files. Redelivery may reuse identical bytes, but must
// never overwrite a file the user has since edited.
func saveIncoming(workspace, dir string, file incomingFile) (string, error) {
	root, err := os.OpenRoot(workspace)
	if err != nil {
		return "", err
	}
	defer root.Close()
	if err = root.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	inbox, err := root.OpenRoot(dir)
	if err != nil {
		return "", err
	}
	defer inbox.Close()
	source, err := os.Open(file.path)
	if err != nil {
		return "", err
	}
	defer source.Close()
	tmp := ".incoming-" + uuid.NewString()
	out, err := inbox.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return "", err
	}
	defer inbox.Remove(tmp)
	hash := sha256.New()
	_, err = io.Copy(io.MultiWriter(out, hash), source)
	if err == nil {
		err = out.Sync()
	}
	closeErr := out.Close()
	if err != nil {
		return "", err
	}
	if closeErr != nil {
		return "", closeErr
	}
	name := fmt.Sprintf("%d-%x-%s", file.messageID, hash.Sum(nil)[:10], inboxName(file.name))
	if err = inbox.Link(tmp, name); errors.Is(err, os.ErrExist) {
		info, statErr := inbox.Lstat(name)
		if statErr != nil {
			return "", statErr
		}
		if !info.Mode().IsRegular() {
			return "", fmt.Errorf("inbox destination is not a regular file")
		}
		existing, openErr := inbox.Open(name)
		if openErr != nil {
			return "", openErr
		}
		defer existing.Close()
		previous := sha256.New()
		if _, err = io.Copy(previous, existing); err != nil {
			return "", err
		}
		if !bytes.Equal(previous.Sum(nil), hash.Sum(nil)) {
			name = fmt.Sprintf("%d-%s-%s", file.messageID, uuid.NewString(), inboxName(file.name))
			if err = inbox.Link(tmp, name); err != nil {
				return "", err
			}
		}
	} else if err != nil {
		return "", err
	}
	directory, err := inbox.Open(".")
	if err != nil {
		return "", err
	}
	defer directory.Close()
	if err = directory.Sync(); err != nil {
		return "", err
	}
	return filepath.Join(dir, name), nil
}

// A reply can arrive after the media store expires or the gateway restarts.
func repliedFiles(workspace, dir string, messageID int) []string {
	root, err := os.OpenRoot(workspace)
	if err != nil {
		return nil
	}
	defer root.Close()
	folder, err := root.OpenRoot(dir)
	if err != nil {
		return nil
	}
	defer folder.Close()
	names, err := fs.ReadDir(folder.FS(), ".")
	if err != nil {
		return nil
	}
	prefix := strconv.Itoa(messageID) + "-"
	var paths []string
	for _, entry := range names {
		if entry.Type().IsRegular() && strings.HasPrefix(entry.Name(), prefix) {
			paths = append(paths, filepath.Join(dir, entry.Name()))
		}
	}
	return paths
}
