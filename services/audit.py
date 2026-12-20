import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from observability.tracing import trace_id

LOGS_DIR = Path(__file__).resolve().parents[1] / "logs"
AUDIT_LOG = LOGS_DIR / "predictions.jsonl"
logger = logging.getLogger(__name__)


def append_json_line(path: Path, record: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as file:
        file.write(json.dumps(record, ensure_ascii=False) + "\n")


def audit_prediction(item_id: int, is_violation: bool, endpoint: str) -> None:
    try:
        append_json_line(AUDIT_LOG, {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "trace_id": trace_id.get(),
            "item_id": item_id,
            "is_violation": is_violation,
            "endpoint": endpoint,
        })
    except Exception:
        logger.exception("Could not write prediction audit")
