import json
from pathlib import Path


def write_report(payload: dict, report_path: Path) -> None:
    report_path.mkdir(parents=True)
    (report_path / "report.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8")

    template = Path(__file__).with_name("report_template.html").read_text(encoding="utf-8")
    report_data = json.dumps(payload, allow_nan=False).replace("<", "\\u003c")
    (report_path / "report.html").write_text(template.replace("__REPORT_DATA__", report_data), encoding="utf-8")
