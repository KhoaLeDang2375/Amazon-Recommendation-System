"""Atomic spool publisher and WebHDFS inspector for Apache Flume -> HDFS ingestion."""
from __future__ import annotations

import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import psycopg

MAX_FLUME_LINE_BYTES = 1048576  # Matches ingestion.sources.spool.deserializer.maxLineLength


class FlumeBridge:
    """Publishes buffered web_live events to Flume spoolDir and inspects HDFS sink status."""

    def __init__(
        self,
        spool_dir: Path,
        webhdfs_base: str = "http://127.0.0.1:9870/webhdfs/v1",
        hdfs_target_dir: str = "/project/raw/web_events/v1",
    ) -> None:
        self.spool_dir = Path(spool_dir)
        self.spool_dir.mkdir(parents=True, exist_ok=True)
        self.webhdfs_base = webhdfs_base.rstrip("/")
        self.hdfs_target_dir = "/" + hdfs_target_dir.strip("/")

    def flush_unsynced_events(self, conn: psycopg.Connection) -> dict[str, Any]:
        """Serialize unsynced web_live rows into an atomic .jsonl file inside Flume's spoolDir."""
        rows = conn.execute(
            """
            SELECT event_id, user_id, parent_asin, category, event_type,
                   rating, review_title, review_text, verified_purchase,
                   helpful_vote, event_time, ingestion_time
            FROM reviews
            WHERE data_split = 'web_live' AND flume_synced = FALSE
            ORDER BY event_time ASC, id ASC
            """
        ).fetchall()

        if not rows:
            return {
                "flushed": False,
                "count": 0,
                "batch_id": None,
                "filename": None,
                "message": "Hiện không có sự kiện mới nào đang chờ đồng bộ qua Flume.",
            }

        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        batch_id = f"web_events_{stamp}_{uuid.uuid4().hex[:8]}"
        filename = f"{batch_id}.jsonl"
        partial_path = self.spool_dir / f".{filename}.partial"
        final_path = self.spool_dir / filename

        lines: list[str] = []
        event_ids: list[str] = []
        for row in rows:
            payload = {
                "event_id": row["event_id"],
                "source": "web_demo",
                "category": row["category"],
                "user_id": row["user_id"],
                "parent_asin": row["parent_asin"],
                "event_type": row["event_type"],
                "rating": row["rating"],
                "title": row["review_title"],
                "text": row["review_text"],
                "verified_purchase": bool(row["verified_purchase"]),
                "helpful_vote": int(row["helpful_vote"] or 0),
                "event_time": row["event_time"].astimezone(timezone.utc).isoformat(),
                "ingestion_time": row["ingestion_time"].astimezone(timezone.utc).isoformat(),
                "timestamp": int(row["event_time"].timestamp() * 1000),
                "batch_id": batch_id,
            }
            line = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
            if len(line.encode("utf-8")) > MAX_FLUME_LINE_BYTES:
                payload["text"] = (payload["text"] or "")[:1000]
                line = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
            lines.append(line)
            event_ids.append(row["event_id"])

        content = "\n".join(lines) + "\n"
        partial_path.write_text(content, encoding="utf-8", newline="\n")
        os.replace(partial_path, final_path)

        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE reviews
                SET flume_synced = TRUE, flume_batch_id = %s
                WHERE event_id = ANY(%s)
                """,
                (batch_id, event_ids),
            )
        conn.commit()

        return {
            "flushed": True,
            "count": len(event_ids),
            "batch_id": batch_id,
            "filename": filename,
            "spool_path": str(final_path),
            "hdfs_target_dir": self.hdfs_target_dir,
            "message": f"Đã gửi {len(event_ids)} sự kiện sang thư mục chờ của Apache Flume ({filename}).",
        }

    def inspect_status(self, conn: psycopg.Connection) -> dict[str, Any]:
        """Inspect DB buffer counts, spoolDir files (.jsonl vs .COMPLETED), and HDFS sink files."""
        counts = conn.execute(
            """
            SELECT
                COUNT(*) FILTER (WHERE data_split = 'web_live') AS total_web_events,
                COUNT(*) FILTER (WHERE data_split = 'web_live' AND flume_synced = FALSE) AS buffered_events,
                COUNT(*) FILTER (WHERE data_split = 'web_live' AND flume_synced = TRUE) AS synced_events
            FROM reviews
            """
        ).fetchone()

        recent_events = conn.execute(
            """
            SELECT r.event_id, r.user_id, r.parent_asin, r.category, r.event_type,
                   r.rating, r.review_title, r.review_text, r.event_time,
                   r.ingestion_time, r.flume_synced, r.flume_batch_id,
                   i.title AS item_title
            FROM reviews r
            LEFT JOIN items i
              ON i.category = r.category AND i.parent_asin = r.parent_asin
            WHERE r.data_split = 'web_live'
            ORDER BY r.ingestion_time DESC, r.id DESC
            LIMIT 40
            """
        ).fetchall()

        spool_files: list[dict[str, Any]] = []
        if self.spool_dir.is_dir():
            for entry in sorted(self.spool_dir.iterdir(), key=lambda p: p.stat().st_mtime, reverse=True):
                if entry.is_dir() or entry.name.startswith("."):
                    continue
                is_completed = entry.name.endswith(".COMPLETED")
                spool_files.append(
                    {
                        "name": entry.name,
                        "status": "COMPLETED" if is_completed else "PENDING_FLUME",
                        "bytes": entry.stat().st_size,
                        "modified_at": datetime.fromtimestamp(entry.stat().st_mtime, tz=timezone.utc).isoformat(),
                    }
                )

        hdfs_status = self._inspect_hdfs()
        return {
            "counts": counts,
            "recent_events": recent_events,
            "spool_dir": str(self.spool_dir),
            "spool_files": spool_files[:20],
            "hdfs": hdfs_status,
        }

    def _inspect_hdfs(self) -> dict[str, Any]:
        """Query WebHDFS NameNode REST API without blocking if HDFS is offline."""
        url = f"{self.webhdfs_base}{self.hdfs_target_dir}?op=LISTSTATUS"
        try:
            with httpx.Client(timeout=2.5) as client:
                resp = client.get(url)
                if resp.status_code == 404:
                    return {
                        "reachable": True,
                        "target_dir": self.hdfs_target_dir,
                        "batches": [],
                        "note": "Thư mục đích trên HDFS chưa có lô sự kiện nào.",
                    }
                resp.raise_for_status()
                statuses = resp.json().get("FileStatuses", {}).get("FileStatus", [])
                batches: list[dict[str, Any]] = []
                for st in sorted(statuses, key=lambda s: s.get("modificationTime", 0), reverse=True)[:15]:
                    name = st.get("pathSuffix", "")
                    sub_path = f"{self.hdfs_target_dir}/{name}"
                    files_in_batch: list[dict[str, Any]] = []
                    if st.get("type") == "DIRECTORY":
                        sub_resp = client.get(f"{self.webhdfs_base}{sub_path}?op=LISTSTATUS")
                        if sub_resp.status_code == 200:
                            for f in sub_resp.json().get("FileStatuses", {}).get("FileStatus", []):
                                fname = f.get("pathSuffix", "")
                                files_in_batch.append(
                                    {
                                        "name": fname,
                                        "bytes": f.get("length", 0),
                                        "state": "WRITING_TMP" if fname.endswith(".tmp") else "FINALIZED",
                                    }
                                )
                    batches.append(
                        {
                            "batch_dir": name,
                            "hdfs_path": sub_path,
                            "modified_at": datetime.fromtimestamp(
                                st.get("modificationTime", 0) / 1000.0, tz=timezone.utc
                            ).isoformat(),
                            "files": files_in_batch,
                        }
                    )
                return {
                    "reachable": True,
                    "target_dir": self.hdfs_target_dir,
                    "batches": batches,
                }
        except Exception as exc:
            return {
                "reachable": False,
                "target_dir": self.hdfs_target_dir,
                "batches": [],
                "error": str(exc),
            }
