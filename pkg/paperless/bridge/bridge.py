"""One systemd socket connection, one JSON request. No caller-controlled code."""
import json
import subprocess
import sys
from pathlib import Path

# The socket is only accessible by picoclaw. Never forward the socket into
# podman: malformed input and diagnostics must not reach a command interpreter.
request = sys.stdin.buffer.readline(131073)
if len(request) > 131072 or not request.endswith(b"\n"):
    sys.exit(1)
scope = Path(__file__).with_name("scope").read_text().strip()
if not scope or json.loads(request).get("scope") != scope:
    sys.exit(1)
owner = int(Path(__file__).with_name("owner").read_text().strip())
if owner <= 0:
    sys.exit(1)
source = Path(__file__).with_name("archive_django.py").read_text()
source = f"OWNER = {owner}\n" + source
result = subprocess.run(
    ["/usr/bin/podman", "exec", "-i", "paperless", "python", "manage.py",
     "shell", "--no-imports", "-v", "0", "-c", source],
    input=request, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=40,
    check=False,
)
if result.returncode:
    sys.exit(1)
try:
    response = json.loads(result.stdout.splitlines()[-1])
except (ValueError, IndexError):
    sys.exit(1)
if "documents" in response:
    print(json.dumps(response, ensure_ascii=False))
