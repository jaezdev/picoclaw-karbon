# Telegram inbox operations

The gateway stores each Telegram attachment in a private sender and chat
folder under workspace/inbox. Keep the workspace private. General filesystem
and shell tools can access other files permitted to the service account.
Do not give untrusted users access to those tools.

## Gateway and indexing

Install both requirements files in a Python virtual environment under
/opt/picoclaw/inbox-tools/venv. Install documents.py, media.py and index_inbox.py
in its parent, owned by root. Provide Poppler, Tesseract with English and
Spanish dictionaries, SQLite FTS5 and an offline faster-whisper Tiny model
in /opt/picoclaw/models/tiny. Enable list_dir and add a gateway systemd drop-in.

```ini
[Unit]
RequiresMountsFor=/var/lib/picoclaw/.picoclaw/workspace/inbox
Wants=picoclaw-archive.socket
After=picoclaw-archive.socket

[Service]
PrivateTmp=yes
Environment=PICOCLAW_INBOX_TOOLS=/opt/picoclaw/inbox-tools
```

PrivateTmp prevents tests or other services from taking ownership of
the gateway download directory. Install the inbox index service and timer
as system units and enable the timer. The private SQLite file includes
extracted text. Protect backups accordingly. The index uses keyword
classification for invoices, receipts and reports. Review labels before
changing archive metadata. Documents over 32 MiB are metadata only.
PDF extraction covers 30 pages with OCR on the first three. Transcription
accepts up to 30 minutes. Media input must be smaller than 512 MiB.
Channel and model timeouts may impose tighter limits.

## Optional Paperless access

Use a dedicated ingestion account. Install the two Python files under
pkg/paperless/bridge in /usr/local/libexec/picoclaw-paperless with root
ownership. Set owner to a file containing the numeric Paperless owner ID
and scope to a file containing the lowercase SHA256 hex digest of the
normalized Telegram account, one NUL byte and the private chat ID.
Render the service template with the rootless Podman user and UID. The
container is named paperless. Install the resulting picoclaw-archive@.service
and picoclaw-archive.socket, enable the socket and restart the gateway.
The bridge depends on Paperless Django internals. Recheck it after upgrades.
Archive searches require successful queue receipts, so preserve the queue.

## Upstream monitoring

Install check-upstream.sh as ~/.local/bin/picoclaw-check-upstream alongside
the two user systemd units in ~/.config/systemd/user. Enable the upstream
timer and inspect journalctl --user -u picoclaw-upstream.service for
pending hashes. Updates require review and deployment.
