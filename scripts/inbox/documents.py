"""Incremental, local document search for one trusted Telegram inbox directory."""

import datetime as dt
import io
import json
import os
import re
import resource
import sqlite3
import stat
import subprocess
import sys
import time
import zipfile
from pathlib import Path

LIMIT = 120_000
MAX_BYTES = 32 << 20
DB = ".inbox.sqlite3"
PAGE = 8000


def command(args, data):
    return subprocess.run(
        args,
        input=data,
        capture_output=True,
        check=True,
        timeout=5,
        env={"PATH": "/usr/bin:/bin", "OMP_THREAD_LIMIT": "1", "LANG": "C.UTF-8"},
    ).stdout


def ocr(data):
    return command(["tesseract", "stdin", "stdout", "-l", "spa+eng"], data).decode()


def pdf(data):
    raw = command(["pdftotext", "-l", "30", "-", "-"], data).decode()
    pages = raw.removesuffix("\f").split("\f")
    for i, page in enumerate(pages[:3], 1):
        if len(page.strip()) < 16:
            try:
                img = command(
                    [
                        "pdftoppm",
                        "-f",
                        str(i),
                        "-l",
                        str(i),
                        "-scale-to",
                        "1800",
                        "-singlefile",
                        "-",
                    ],
                    data,
                )
                pages[i - 1] = page + "\n" + ocr(img)
            except (OSError, subprocess.SubprocessError):
                if not raw.strip():
                    raise
    return "\n".join(pages)


def office(data, ext):
    from defusedxml.ElementTree import fromstring

    with zipfile.ZipFile(io.BytesIO(data)) as z:
        if ext.startswith("doc"):
            names = ["word/document.xml"]
        else:
            names = sorted(
                (
                    n
                    for n in z.namelist()
                    if re.fullmatch(r"ppt/slides/slide\d+.xml", n)
                ),
                key=lambda n: int(re.search(r"\d+", n)[0]),
            )[:150]
        if not names:
            raise ValueError
        budget = 16 << 20
        for name in names:
            budget -= z.getinfo(name).file_size
            if budget < 0:
                raise ValueError
            root = fromstring(z.read(name))
            for paragraph in root.findall(".//{*}p"):
                yield "".join(t.text or "" for t in paragraph.findall(".//{*}t"))


def sheets(data):
    from python_calamine import CalamineWorkbook

    with CalamineWorkbook.from_filelike(io.BytesIO(data)) as book:
        for i, name in enumerate(book.sheet_names[:25]):
            yield name
            sheet = book.get_sheet_by_index(i)
            if sheet.total_width * sheet.total_height > 2_000_000:
                raise ValueError
            for row in sheet.iter_rows():
                yield "\t".join(map(str, row))


def extract(data, ext):
    if ext == "pdf":
        yield pdf(data)
    elif ext in ("docx", "pptx", "docm", "pptm"):
        yield from office(data, ext)
    elif ext in ("xlsx", "xls", "xlsm", "xlsb", "ods"):
        yield from sheets(data)
    elif ext in ("png", "jpg", "jpeg", "webp", "bmp", "tiff", "tif", "gif"):
        from PIL import Image, ImageOps

        Image.MAX_IMAGE_PIXELS = 25_000_000
        with Image.open(io.BytesIO(data)) as image:
            image.thumbnail((2400, 2400))
            buf = io.BytesIO()
            ImageOps.exif_transpose(image).convert("RGB").save(buf, "PNG")
            yield ocr(buf.getvalue())
    elif ext == "zip":
        with zipfile.ZipFile(io.BytesIO(data)) as z:
            for entry in z.infolist()[:2000]:
                yield entry.filename[:512]
    else:
        if data.startswith((b"\xff\xfe", b"\xfe\xff")):
            yield data.decode("utf-16", "replace")
        elif b"\0" not in data[:8192]:
            try:
                yield data.decode("utf-8-sig")
            except UnicodeDecodeError:
                if ext in ("txt", "csv", "tsv", "md"):
                    yield data.decode("cp1252", "replace")


def worker(ext, offset):
    resource.setrlimit(resource.RLIMIT_AS, (640 << 20, 640 << 20))
    resource.setrlimit(resource.RLIMIT_CPU, (7, 8))
    resource.setrlimit(resource.RLIMIT_FSIZE, (0, 0))
    data = sys.stdin.buffer.read(MAX_BYTES + 1)
    if len(data) > MAX_BYTES:
        return {"status": "oversize"}
    if offset >= 0:
        with zipfile.ZipFile(io.BytesIO(data)) as z:
            items = z.infolist()
            entries = [
                {
                    "name": e.filename[:256],
                    "size": e.file_size,
                    "compressed": e.compress_size,
                    "encrypted": bool(e.flag_bits & 1),
                }
                for e in items[offset : offset + 20]
            ]
            end = offset + len(entries)
            return {
                "entries": entries,
                "entry_count": len(items),
                "next_offset": end if end < len(items) else None,
            }
    lines, remaining = [], LIMIT
    for part in extract(data, ext):
        lines.append(part[:remaining])
        remaining -= len(part) + 1
        if remaining <= 0:
            break
    body = "\n".join(lines).replace("\0", " ").strip()
    return {
        "text": body,
        "status": "truncated"
        if remaining <= 0
        else ("indexed" if body else "metadata_only"),
    }


def convert(name, info, deadline, offset=-1):
    if info.st_size > MAX_BYTES:
        return {"status": "oversize"}
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as src:
        if signature(os.fstat(fd)) != signature(info):
            raise ValueError("file changed")
        try:
            proc = subprocess.run(
                [
                    sys.executable,
                    "-I",
                    "-B",
                    __file__,
                    "--worker",
                    suffix(name),
                    str(offset),
                ],
                stdin=src,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                check=True,
                timeout=max(0.1, min(9, deadline - time.monotonic())),
            )
            return json.loads(proc.stdout)
        except subprocess.TimeoutExpired:
            return {"status": "timeout"}
        except (subprocess.CalledProcessError, ValueError):
            return {"status": "extraction_failed"}


def category(name, body):
    sample = (name.replace("_", " ") + "\n" + body[:4000]).lower()
    for label, keywords in (
        ("invoice", "invoices?|facturas?|cfdi"),
        ("receipt", "receipts?|recibos?|comprobante de pago|ticket de compra"),
        ("report", "reports?|informes?|reportes?"),
    ):
        if re.search(r"\b(" + keywords + r")\b", sample):
            return label
    return "other"


def suffix(name):
    return Path(name).suffix.lower().lstrip(".")


def signature(info):
    return f"{info.st_ino}-{info.st_ctime_ns}-{info.st_size}"


def files():
    result = {}
    with os.scandir(".") as it:
        for i, entry in enumerate(it):
            if i >= 20000:
                raise ValueError("directory too large")
            if entry.name.startswith(".") or not entry.is_file(follow_symlinks=False):
                continue
            info = entry.stat(follow_symlinks=False)
            if (
                info.st_nlink == 1
                and os.fsencode(entry.name).decode(errors="replace") == entry.name
            ):
                result[entry.name] = info
    return result


def search(db, req, offset):
    filters, args = [], []
    tokens = re.findall(r"[^\W_]+", req.get("query", "")[:512])[:12]
    if tokens:
        filters.append("docs MATCH ?")
        args.append(" AND ".join('"' + t + '"*' for t in tokens))
    if req.get("filename"):
        filters.append("instr(lower(filename),lower(?))>0")
        args.append(req["filename"])
    for key in ("category", "extension"):
        if req.get(key):
            filters.append(key + "=?")
            args.append(req[key].lower().lstrip("."))
    if req.get("since"):
        since = dt.datetime.fromisoformat(req["since"])
        filters.append("modified>=?")
        args.append(since.timestamp())
    sql = """SELECT filename,size,modified,category,status,
        snippet(docs,1,'','','…',18) AS snippet FROM docs"""
    if filters:
        sql += " WHERE " + " AND ".join(filters)
    sql += " ORDER BY modified DESC,filename LIMIT 11 OFFSET ?"
    rows = [dict(r) for r in db.execute(sql, args + [offset])]
    for row in rows:
        row["snippet"] = row["snippet"][:480]
    return {
        "results": rows[:10],
        "next_offset": offset + 10 if len(rows) > 10 else None,
    }


def main(req):
    action = req["action"]
    if action not in ("search", "index", "inspect", "read"):
        raise ValueError
    deadline = time.monotonic() + (20 if action == "index" else 12)
    offset = int(req.get("offset", 0))
    if not 0 <= offset <= 1_000_000:
        raise ValueError
    for side in ("", "-journal", "-wal", "-shm"):
        path = DB + side
        if os.path.lexists(path):
            s = os.lstat(path)
            if (
                not stat.S_ISREG(s.st_mode)
                or s.st_nlink != 1
                or s.st_uid != os.geteuid()
                or s.st_mode & 0o077
            ):
                raise ValueError
    db = sqlite3.connect(DB, timeout=1)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA temp_store=MEMORY")
    db.execute("""CREATE VIRTUAL TABLE IF NOT EXISTS docs USING fts5(
        filename,body,category,extension UNINDEXED,size UNINDEXED,modified UNINDEXED,
        status UNINDEXED,signature UNINDEXED,tokenize='unicode61 remove_diacritics 2')""")
    target = req.get("filename") if action in ("inspect", "read") else None
    current = files()
    if action in ("inspect", "read") and target not in current:
        return {"error": "File not found in this inbox"}
    if action == "inspect" and suffix(target) == "zip":
        return convert(target, current[target], deadline, offset)

    # Drop stale content before refreshing, so searches cannot return deleted files.
    db.execute("BEGIN IMMEDIATE")
    known = {}
    for row in db.execute("SELECT rowid,filename,signature FROM docs").fetchall():
        name = row["filename"]
        if name in current and signature(current[name]) == row["signature"]:
            known[name] = row["rowid"]
        else:
            db.execute("DELETE FROM docs WHERE rowid=?", (row["rowid"],))
    db.commit()
    todo = (
        [target]
        if target and target not in known
        else (
            []
            if target
            else sorted(
                current.keys() - known.keys(), key=lambda n: -current[n].st_mtime
            )
        )
    )
    processed = 0
    statuses = {}
    for name in todo[:100]:
        if deadline - time.monotonic() < 2:
            break
        info = current[name]
        item = convert(name, info, deadline)
        if item["status"] == "timeout" and time.monotonic() >= deadline - 0.2:
            break
        body = item.get("text", "")
        status = item["status"]
        db.execute("BEGIN IMMEDIATE")
        if signature(os.lstat(name)) == signature(info):
            db.execute("DELETE FROM docs WHERE filename=?", (name,))
            cur = db.execute(
                "INSERT INTO docs VALUES(?,?,?,?,?,?,?,?)",
                (
                    name,
                    body,
                    category(name, body),
                    suffix(name),
                    info.st_size,
                    info.st_mtime,
                    status,
                    signature(info),
                ),
            )
            known[name] = cur.lastrowid
            processed += 1
            statuses[status] = statuses.get(status, 0) + 1
        db.commit()
    summary = {
        "processed": processed,
        "pending": len(todo) - processed,
        "statuses": statuses,
    }
    if action == "index":
        return summary
    if action == "search":
        db.set_progress_handler(lambda: int(time.monotonic() > deadline + 1), 10000)
        return {**summary, **search(db, req, offset)}
    row = db.execute(
        """SELECT filename,size,modified,category,status,body FROM docs
                        WHERE rowid=? AND filename=?""",
        (known.get(target), target),
    ).fetchone()
    if not row:
        return {"error": "Indexing incomplete, retry"}
    result = dict(row)
    body = result.pop("body")
    result["characters"] = len(body)
    if action == "read":
        result["text"] = body[offset : offset + PAGE]
        result["next_offset"] = offset + PAGE if offset + PAGE < len(body) else None
    return result


if __name__ == "__main__":
    os.umask(0o077)
    if len(sys.argv) == 4 and sys.argv[1] == "--worker":
        print(json.dumps(worker(sys.argv[2], int(sys.argv[3]))))
    else:
        try:
            directory = os.open(sys.argv[1], os.O_DIRECTORY | os.O_NOFOLLOW)
            os.fchdir(directory)
            os.close(directory)
            result = main(json.loads(sys.stdin.buffer.read(8193)))
        except sqlite3.OperationalError:
            result = {"error": "Index busy or unavailable, retry"}
        except (
            OSError,
            ValueError,
            TypeError,
            KeyError,
            IndexError,
            AttributeError,
            OverflowError,
        ):
            result = {"error": "Invalid request or unavailable inbox"}
        print(json.dumps(result, ensure_ascii=False))
