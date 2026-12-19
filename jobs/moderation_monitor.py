import asyncio
import fcntl
from datetime import datetime, timezone

from clients.postgres import get_pg_connection
from services.audit import LOGS_DIR, append_json_line

LOG_FILE = LOGS_DIR / "moderation_monitor.log"
LOCK_FILE = LOGS_DIR / "moderation_monitor.lock"
ALERT_AGE_S = 600


async def collect_metrics() -> dict:
    record = {"trace_id": None, "checked_at": datetime.now(timezone.utc).isoformat()}
    try:
        async with get_pg_connection() as connection:
            row = await connection.fetchrow(
                """SELECT
                    (SELECT count(*) FROM moderation_results WHERE status = 'pending') AS pending_count,
                    (SELECT COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::float8
                     FROM moderation_results WHERE status = 'pending') AS oldest_pending_age_s,
                    (SELECT count(*) FROM outbox WHERE published_at IS NULL) AS unpublished_count,
                    (SELECT COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::float8
                     FROM outbox WHERE published_at IS NULL) AS oldest_unpublished_age_s,
                    (SELECT count(*) FROM moderation_results
                     WHERE status = 'failed' AND processed_at >= now() - interval '1 hour') AS failed_last_hour"""
            )
        return {
            **record, "ok": True, **dict(row),
            "alert": row["oldest_pending_age_s"] > ALERT_AGE_S,
        }
    except Exception as error:
        return {**record, "ok": False, "error": str(error) or type(error).__name__}


def main() -> int:
    LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    with LOCK_FILE.open("a", encoding="utf-8") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 0
        record = asyncio.run(collect_metrics())
        append_json_line(LOG_FILE, record)
        return 0 if record["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
