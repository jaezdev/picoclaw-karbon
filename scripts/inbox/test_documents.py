import json
import subprocess
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont


class Documents(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def call(self, action, **options):
        return json.loads(
            subprocess.check_output(
                [sys.executable, Path(__file__).with_name("documents.py"), self.root],
                input=json.dumps(dict(action=action, **options)).encode(),
                timeout=25,
            )
        )

    def test_search(self):
        file = self.root / "b.csv"
        file.write_text("Factura,México\n" + "x" * 9000)
        self.assertEqual(self.call("index")["processed"], 1)
        self.assertEqual(self.call("index")["processed"], 0)
        self.assertEqual((self.root / ".inbox.sqlite3").stat().st_mode & 0o777, 0o600)
        result = self.call(
            "search", extension=".csv", query="mexico", since="2000-01-01"
        )
        self.assertEqual(result["results"][0]["category"], "invoice")
        first = self.call("read", filename=file.name)
        second = self.call("read", filename=file.name, offset=first["next_offset"])
        self.assertEqual(first["text"] + second["text"], file.read_text())
        file.write_text("Recibo")
        self.assertEqual(self.call("search", query="invoice")["results"], [])
        self.assertEqual(
            self.call("inspect", filename=file.name)["category"], "receipt"
        )
        file.unlink()
        self.assertEqual(self.call("search")["results"], [])

    def test_boundary(self):
        (self.root / "link").symlink_to(__file__)
        for name in ("link", "../outside", ".inbox.sqlite3", "/etc/hosts"):
            self.assertIn("error", self.call("read", filename=name))
        with zipfile.ZipFile(self.root / "archive.zip", "w") as z:
            z.writestr("../escape", "secret")
        self.assertEqual(
            self.call("inspect", filename="archive.zip")["entries"][0]["name"],
            "../escape",
        )
        self.assertFalse((self.root / "escape").exists())
        self.assertEqual(self.call("search", query="secret")["results"], [])

    def test_office(self):
        for ext, path in (
            ("pptx", "ppt/slides/slide1.xml"),
            ("docx", "word/document.xml"),
        ):
            with zipfile.ZipFile(self.root / ("test." + ext), "w") as z:
                z.writestr(
                    path, '<doc xmlns="urn:test"><p><r><t>Report data</t></r></p></doc>'
                )
        self.assertEqual(len(self.call("search", category="report")["results"]), 2)
        with zipfile.ZipFile(self.root / "test.xlsx", "w") as z:
            z.writestr(
                "_rels/.rels",
                '<Relationships><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>',
            )
            z.writestr(
                "xl/workbook.xml",
                '<workbook xmlns:r="urn:r"><sheets><sheet name="Demo" sheetId="1" r:id="rId1"/></sheets></workbook>',
            )
            z.writestr(
                "xl/_rels/workbook.xml.rels",
                '<Relationships><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/></Relationships>',
            )
            z.writestr(
                "xl/worksheets/sheet1.xml",
                '<worksheet><dimension ref="A1:A1"/><sheetData><row r="1"><c r="A1"><v>12345</v></c></row></sheetData></worksheet>',
            )
        self.assertIn("12345", self.call("read", filename="test.xlsx")["text"])

    def test_ocr(self):
        img = Image.new("RGB", (900, 240), "white")
        ImageDraw.Draw(img).text(
            (40, 70),
            "INVOICE 12345",
            fill="black",
            font=ImageFont.load_default(size=80),
        )
        for name in ("scan.png", "scan.pdf"):
            img.save(self.root / name)
            result = self.call("read", filename=name)
            self.assertIn("12345", result["text"], result)
            self.assertEqual(result["category"], "invoice")


if __name__ == "__main__":
    unittest.main()
