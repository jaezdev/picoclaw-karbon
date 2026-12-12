"""Run with python -m unittest discover -s scripts/inbox -p test_media.py."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

from imageio_ffmpeg import get_ffmpeg_exe


class MediaTest(unittest.TestCase):
    def setUp(self):
        box = tempfile.TemporaryDirectory()
        self.addCleanup(box.cleanup)
        self.box = Path(box.name)
        subprocess.run([get_ffmpeg_exe(), "-v", "error", "-f", "lavfi", "-i",
                        "color=blue:s=160x120:d=1", "-f", "lavfi", "-i",
                        "sine=duration=1", self.box / "clip.mp4"], check=True)

    def request(self, action, filename="clip.mp4", success=True, **options):
        req = dict(action=action, filename=filename, **options)
        run = subprocess.run([sys.executable, Path(__file__).with_name("media.py"), self.box],
                             input=json.dumps(req), capture_output=True, text=True, timeout=45)
        self.assertLess(len(run.stdout.encode()), 16384)
        result = json.loads(run.stdout)
        self.assertEqual(result["ok"], success, result)
        self.assertEqual(run.returncode, 0 if success else 1)
        if success:
            path = self.box / result["filename"]
            self.assertEqual(path.parent, self.box)
            self.assertFalse(path.is_symlink())
            self.assertEqual(path.stat().st_size, result["bytes"])
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        return result

    def test_formats(self):
        for fmt in ("mp3", "ogg", "m4a", "wav", "flac", "mp4", "webm"):
            with self.subTest(fmt=fmt):
                name = self.request("convert", format=fmt)["filename"]
                self.assertTrue(name.endswith("." + fmt))
                subprocess.run([get_ffmpeg_exe(), "-v", "error", "-xerror", "-i",
                                self.box / name, "-f", "null", "-"], check=True)

    def test_unique_audio(self):
        first = self.request("extract_audio")["filename"]
        second = self.request("extract_audio")["filename"]
        self.assertNotEqual(first, second)
        self.assertTrue(first.endswith(".mp3"))

    def test_invalid_inputs(self):
        (self.box / "alias").symlink_to("clip.mp4")
        (self.box / "list").write_text("#EXTM3U\nclip.mp4\n")
        os.mkfifo(self.box / "fifo")
        before = set(self.box.iterdir())
        for name in ("alias", "fifo", "list", "../clip.mp4", "/etc/passwd", ""):
            self.request("extract_audio", name, success=False)
        self.request("extract_audio", format="mp4", success=False)
        self.request("convert", format="invalid", success=False)
        self.assertEqual(before, set(self.box.iterdir()))

    @unittest.skipUnless(shutil.which("espeak-ng") and os.environ.get("PICOCLAW_WHISPER_MODEL"),
                         "requires espeak-ng and a local model")
    def test_local_transcription(self):
        subprocess.run(["espeak-ng", "-s", "135", "-w", self.box / "test.wav",
                        "Hello, this is a test of the local audio processing system."], check=True)
        result = self.request("transcribe", "test.wav", language="en")
        self.assertIn("hello", result["text"].lower())
        self.assertEqual((self.box / result["filename"]).read_text().strip(), result["text"])


if __name__ == "__main__":
    unittest.main()
