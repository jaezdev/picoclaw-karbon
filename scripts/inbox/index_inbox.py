"""Refresh each private Telegram index. Log aggregate counts only."""

import json
import re
import subprocess
import sys
import time
from pathlib import Path


def run(inbox, state):
    deadline = time.monotonic() + 93
    cursor = state / "cursor"
    last = cursor.read_text().strip() if cursor.exists() else ""
    folders = sorted(
        (
            p
            for p in inbox.iterdir()
            if re.fullmatch(r"telegram-[a-f0-9]{20}", p.name)
            and not p.is_symlink()
            and p.is_dir()
        ),
        key=lambda p: (p.name <= last, p.name),
    )
    done = processed = pending = errors = 0
    for folder in folders:
        if time.monotonic() + 27 > deadline:
            break
        cursor.write_text(folder.name)
        done += 1
        try:
            output = subprocess.check_output(
                [
                    sys.executable,
                    "-I",
                    Path(__file__).with_name("documents.py"),
                    folder,
                ],
                input=b'{"action":"index"}',
                timeout=27,
                stderr=subprocess.DEVNULL,
            )
            summary = json.loads(output)
            processed += summary["processed"]
            pending += summary["pending"]
        except (OSError, subprocess.SubprocessError, KeyError, ValueError):
            errors += 1
    print(
        f"folders={done} deferred={len(folders) - done} processed={processed}"
        f" pending={pending} errors={errors}"
    )
    return int(errors > 0)


if __name__ == "__main__":
    sys.exit(run(Path(sys.argv[1]), Path(sys.argv[2])))
