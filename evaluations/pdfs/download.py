import argparse
import io
import os
import urllib.request
from pathlib import Path

import pypdfium2
import yaml

SCANNED_DPI = 200
SOURCES_FILE = Path(__file__).parent / "sources.yaml"


def __download(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": "documents-vector-search-evaluation"})
    with urllib.request.urlopen(request) as response:
        return response.read()


def __rasterize(pdf_bytes: bytes) -> bytes:
    document = pypdfium2.PdfDocument(pdf_bytes)
    images = [page.render(scale=SCANNED_DPI / 72).to_pil().convert("RGB") for page in document]
    output = io.BytesIO()
    images[0].save(output, format="PDF", save_all=True, append_images=images[1:], resolution=SCANNED_DPI)
    return output.getvalue()


def __save(source: dict, output_folder: Path):
    target = output_folder / source["name"]
    if target.exists():
        print(f"Skip existing: {target}")
        return

    content = __download(source["url"])
    if source.get("scanned"):
        content = __rasterize(content)

    temporary_target = target.with_name(target.name + ".part")
    temporary_target.write_bytes(content)
    os.replace(temporary_target, target)
    print(f"Saved: {target}")


ap = argparse.ArgumentParser(description="Download the PDF evaluation corpus")
ap.add_argument("--outputFolder", default="./data/eval-files/pdfs", help="Folder for the downloaded PDF files")
args = ap.parse_args()

output_folder = Path(args.outputFolder)
output_folder.mkdir(parents=True, exist_ok=True)

for source in yaml.safe_load(SOURCES_FILE.read_text(encoding="utf-8"))["sources"]:
    __save(source, output_folder)
