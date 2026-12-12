"""Offline inbox media operations. One JSON request and response per process."""
import json
import os
import re
import stat
import subprocess
import sys
import tempfile
import uuid

AUDIO = {"mp3": "mp3", "m4a": "ipod", "wav": "wav", "ogg": "ogg", "flac": "flac"}
VIDEO = {"mp4": "libx264", "webm": "libvpx-vp9"}
MAX_BYTES = 512 * 1024**2
MAX_SECONDS = 1800


def convert(source, target, fmt):
    from imageio_ffmpeg import get_ffmpeg_exe

    # Only inherit the already-open source as input. Disable network, file
    # protocols and playlist demuxers even when the extension is misleading.
    args = [get_ffmpeg_exe(), "-nostdin", "-v", "error", "-threads", "2",
            "-protocol_whitelist", "fd", "-format_whitelist",
            "mov,matroska,avi,mpeg,mpegts,flv,ogg,wav,mp3,aac,flac,aiff,asf,amr,ac3",
            "-fd", "0", "-i", "fd:", "-map_metadata", "-1", "-map_chapters", "-1"]
    if fmt in VIDEO:
        args += ["-map", "0:V:0", "-map", "0:a:0?", "-c:v", VIDEO[fmt],
                 "-vf", "pad=ceil(iw/2)*2:ceil(ih/2)*2", "-pix_fmt", "yuv420p"]
        args += ["-preset", "veryfast"] if fmt == "mp4" else ["-deadline", "realtime"]
        mux = fmt
    else:
        args += ["-map", "0:a:0", "-vn"]
        if fmt == "pcm":
            args += ["-ac", "1", "-ar", "16000", "-t", str(MAX_SECONDS + 1)]
            mux = "s16le"
        else:
            mux = AUDIO[fmt]
    args += ["-threads", "2", "-fs", str(MAX_BYTES), "-f", mux, "-fd", "1", "fd:"]
    subprocess.run(args, stdin=source, stdout=target, stderr=subprocess.DEVNULL,
                   timeout=240, check=True)
    size = os.fstat(target.fileno()).st_size
    if not 0 < size < MAX_BYTES:
        raise ValueError("Empty output or output exceeds 512 MiB")


def transcribe(source, target, language):
    os.environ["HF_HUB_OFFLINE"] = "1"
    import numpy as np
    from faster_whisper import WhisperModel

    with tempfile.TemporaryFile() as raw:
        convert(source, raw, "pcm")
        if os.fstat(raw.fileno()).st_size > MAX_SECONDS * 32000:
            raise ValueError("Transcription is limited to 30 minutes")
        raw.seek(0)
        samples = np.fromfile(raw, dtype="<i2").astype(np.float32) / 32768
    model = WhisperModel(os.getenv("PICOCLAW_WHISPER_MODEL", "/opt/picoclaw/models/tiny"),
                         local_files_only=True, device="cpu", cpu_threads=2, compute_type="int8")
    if language and language not in model.supported_languages:
        raise ValueError("Unsupported transcription language")
    segments, info = model.transcribe(samples, language=language or None, beam_size=2,
                                      condition_on_previous_text=False)
    text = "\n".join(s.text.strip() for s in segments).strip()
    if not text:
        raise ValueError("No speech detected")
    target.write((text + "\n").encode())
    return dict(language=info.language, text=text[:2000], truncated=len(text) > 2000)


def process(directory, req):
    if not isinstance(req, dict) or not all(isinstance(v, str) for v in req.values()):
        raise ValueError("Expected a JSON object with string fields")
    name = req.get("filename", "")
    if not name or name in (".", "..") or "/" in name or "\x00" in name:
        raise ValueError("Expected a single inbox filename")
    action = req.get("action")
    fmt = req.get("format", "").lower()
    if action == "transcribe":
        fmt = "txt"
    elif action == "extract_audio":
        fmt = fmt or "mp3"
        if fmt not in AUDIO:
            raise ValueError("Unsupported audio format")
    elif action != "convert" or fmt not in AUDIO | VIDEO:
        raise ValueError("Unsupported action or format")
    stem = re.sub(r"[^a-zA-Z0-9_-]", "_", os.path.splitext(name)[0])[:64]
    output = f"{stem}-{uuid.uuid4().hex}.{fmt}"
    flags = os.O_NOFOLLOW | os.O_NONBLOCK
    root = os.open(directory, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        with os.fdopen(os.open(name, flags | os.O_RDONLY, dir_fd=root), "rb") as source:
            meta = os.fstat(source.fileno())
            if not stat.S_ISREG(meta.st_mode) or not 0 < meta.st_size <= MAX_BYTES:
                raise ValueError("Expected a regular file up to 512 MiB")
            temp = "." + output + ".partial"
            fd = os.open(temp, flags | os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600, dir_fd=root)
            try:
                extra = {}
                with os.fdopen(fd, "wb") as target:
                    if action == "transcribe":
                        lang = req.get("language")
                        extra = transcribe(source, target, None if lang == "auto" else lang)
                    else:
                        convert(source, target, fmt)
                    target.flush()
                    size = os.fstat(fd).st_size
                os.link(temp, output, src_dir_fd=root, dst_dir_fd=root, follow_symlinks=False)
                return dict(ok=True, filename=output, bytes=size, **extra)
            finally:
                os.unlink(temp, dir_fd=root)
    finally:
        os.close(root)


if __name__ == "__main__":
    try:
        request = sys.stdin.buffer.read(8193)
        if len(request) > 8192 or len(sys.argv) != 2:
            raise ValueError("Expected directory and request up to 8192 bytes")
        result = process(sys.argv[1], json.loads(request))
    except subprocess.TimeoutExpired:
        result = dict(ok=False, error="Media conversion timed out")
    except subprocess.CalledProcessError:
        result = dict(ok=False, error="Invalid media, missing stream or unsupported codec")
    except ValueError as exc:
        result = dict(ok=False, error=str(exc)[:200])
    except Exception as exc:
        result = dict(ok=False, error=f"Local media processing failed ({type(exc).__name__})")
    print(json.dumps(result, ensure_ascii=False))
    sys.exit(0 if result["ok"] else 1)
