from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile

from contract import validate

ROOT = Path(__file__).resolve().parent.parent
LATEST = ROOT / "runs" / "continuous-latest.json"
ARCHIVED = ROOT / "evidence" / "continuous" / "verification.json"
REPLAY_PATH = "evidence/inventory-dd3b3qlb/verification.json"


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def atomic_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as file:
        pending = Path(file.name)
        try:
            json.dump(value, file, indent=2)
            file.write("\n")
            file.close()
            pending.replace(path)
        finally:
            pending.unlink(missing_ok=True)


def read_snapshot(path=None):
    if path is None:
        path = LATEST if LATEST.exists() else ARCHIVED
    try:
        return validate(read_json(path))
    except FileNotFoundError:
        return None
