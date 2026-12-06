"""
Base job store class with common operations for both scraper and enrichment jobs.

This module provides:
- Base class with shared job operations
- Common read/write helpers
- Event streaming support
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import sqlite3

from . import db

logger = logging.getLogger(__name__)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class JobStoreBase:
    """Base class for job operations shared across scraper and enrichment.

    Connection lifecycle (2026-12-06): stores live for the duration of a job,
    but a job's thread-local connection may be closed underneath them —
    db.recycle_db() closes the conn shared by ALL async tasks on the thread
    whenever any one of them hits a BUSY error. A conn captured in __init__
    then goes stale, and every later store call raised 'Cannot operate on a
    closed database' (2026-12-05 cascade: store.is_job_cancelled runs in every
    crawl task's cancellation check → ~40 tasks checkpointed FAILED in 90s).
    `conn` is therefore resolved per access: an explicitly injected conn
    (tests own its lifetime) is used as-is; otherwise the LIVE thread-local
    is fetched, which transparently reconnects after a recycle.
    """

    def __init__(self, conn: Optional[sqlite3.Connection] = None):
        self._injected_conn = conn

    @property
    def conn(self) -> sqlite3.Connection:
        """The connection to use for the next statement (see class docstring)."""
        if self._injected_conn is not None:
            return self._injected_conn
        return db.get_db()

    def create_job(
        self,
        job_id: str,
        user_id: str,
        job_type: str,  # 'scraper' or 'enrichment'
        **kwargs: Any,
    ) -> None:
        """
        Create a new job.

        Common kwargs: parent_job_id
        Scraper kwargs: query, regions, total_tasks
        Enrichment kwargs: total, filename, domain_col
        """
        now = _now()
        columns = ["job_id", "user_id", "job_type", "status", "created_at", "updated_at"]
        values = [job_id, user_id, job_type, "queued", now, now]

        # Handle optional parent_job_id for chaining
        if parent_job_id := kwargs.get("parent_job_id"):
            columns.append("parent_job_id")
            values.append(parent_job_id)

        # Handle optional display_name for scraper jobs
        if display_name := kwargs.get("display_name"):
            columns.append("display_name")
            values.append(display_name)

        # Handle optional group_name (campaign bucket: multi-keyword search
        # batches launched together, grouped in the UI, merged-downloadable)
        if group_name := kwargs.get("group_name"):
            columns.append("group_name")
            values.append(group_name)

        # Scraper-specific fields
        if job_type == "scraper":
            columns.extend(["query", "regions", "total_tasks", "done_tasks", "result_count"])
            values.extend([
                kwargs.get("query", ""),
                json.dumps(kwargs.get("regions", {})),
                kwargs.get("total_tasks", 0),
                0,
                0,
            ])

        # Enrichment-specific fields
        elif job_type == "enrichment":
            columns.extend(["total", "processed", "emails_found", "filename", "domain_col", "original_filename",
                           "name_col", "first_name_col", "last_name_col", "cascade_config", "max_results",
                           "selected_providers", "used_providers",
                           "linkedin_url_col", "phone_col", "company_name_col", "existing_email_col",
                           "normalize_domains", "dedupe_by_domain", "deduped_rows", "dedupe_skipped_domains",
                           "source_type", "website_only", "tam_sources", "tam_budget_mode"])
            values.extend([
                kwargs.get("total", 0),
                0,
                0,
                kwargs.get("filename", ""),
                kwargs.get("domain_col", ""),
                kwargs.get("original_filename", ""),
                kwargs.get("name_col", ""),
                kwargs.get("first_name_col", ""),
                kwargs.get("last_name_col", ""),
                kwargs.get("cascade_config", ""),
                kwargs.get("max_results", 5),
                kwargs.get("selected_providers", ""),
                kwargs.get("used_providers", ""),
                kwargs.get("linkedin_url_col", ""),
                kwargs.get("phone_col", ""),
                kwargs.get("company_name_col", ""),
                kwargs.get("existing_email_col", ""),
                1 if kwargs.get("normalize_domains", True) else 0,
                1 if kwargs.get("dedupe_by_domain", True) else 0,
                kwargs.get("deduped_rows", 0),
                kwargs.get("dedupe_skipped_domains", ""),
                kwargs.get("source_type", ""),
                1 if kwargs.get("website_only", False) else 0,
                kwargs.get("tam_sources", ""),
                kwargs.get("tam_budget_mode", ""),
            ])

        placeholders = ",".join(["?" for _ in columns])
        self.conn.execute(
            f"INSERT INTO jobs ({','.join(columns)}) VALUES ({placeholders})",
            values,
        )
        self.conn.commit()

    def set_running(self, job_id: str) -> None:
        self.conn.execute(
            "UPDATE jobs SET status='running', updated_at=? WHERE job_id=?",
            (_now(), job_id),
        )
        self.conn.commit()

    def set_runner_phase(self, job_id: str, phase: str) -> None:
        """Durable runner-phase marker (PR4, 2026-12-04): crawling →
        finalizing → caching → done. Survives journald rotation so a wedged
        runner is diagnosable from the job row alone. Best-effort — a missing
        runner_phase column (older installs mid-deploy) must never fail a run.
        """
        try:
            self.conn.execute(
                "UPDATE jobs SET runner_phase=?, updated_at=? WHERE job_id=?",
                (phase, _now(), job_id),
            )
            self.conn.commit()
        except sqlite3.Error:
            try:
                self.conn.rollback()
            except sqlite3.Error:
                pass

    def set_done(self, job_id: str, output_path: str) -> None:
        self.conn.execute(
            "UPDATE jobs SET status='done', output_path=?, updated_at=? WHERE job_id=?",
            (output_path, _now(), job_id),
        )
        self.conn.commit()

    def _mark_done_and_cleanup(self, job_id: str, output_path) -> None:
        """Mark a job done and remove its operational residue (checkpoints).

        Done jobs never resume, so their per-row checkpoints (used only for
        resume) are dead weight — deleting them here prevents the
        job_checkpoints table from growing without bound. Best-effort: a
        cleanup failure must not prevent the job from being marked done.
        (Progress events are bounded separately by the daily prune_old_job_events
        loop; the SSE 'done' event reads the jobs row, not events.)
        """
        self.set_done(job_id, str(output_path))
        try:
            self.cleanup_checkpoints(job_id)
        except Exception as e:
            import logging
            logging.getLogger(__name__).warning(
                "Job %s: post-done checkpoint cleanup failed: %s", job_id, e
            )

    def update_result_count(self, job_id: str, count: int) -> None:
        """Update result count for a job."""
        self.conn.execute(
            "UPDATE jobs SET result_count=?, updated_at=? WHERE job_id=?",
            (count, _now(), job_id),
        )
        self.conn.commit()

    def update_used_providers(self, job_id: str, provider: str) -> None:
        """
        Append a provider to the used_providers list for a job.

        This is additive - subsequent calls accumulate providers in the order they were called.
        The contacts_db provider is added automatically on job creation.

        Args:
            job_id: The job to update
            provider: Provider name (e.g., 'blitz', 'wizleads', 'better_enrich')
        """
        existing = self.conn.execute(
            "SELECT used_providers FROM jobs WHERE job_id=?",
            (job_id,),
        ).fetchone()

        if not existing:
            logger.warning(f"Job {job_id} not found when updating used_providers")
            return

        providers_str = existing["used_providers"] or ""
        try:
            providers = json.loads(providers_str) if providers_str else []
        except (json.JSONDecodeError, TypeError):
            providers = []

        if provider not in providers:
            providers.append(provider)
            self.conn.execute(
                "UPDATE jobs SET used_providers=?, updated_at=? WHERE job_id=?",
                (json.dumps(providers), _now(), job_id),
            )
            self.conn.commit()

    def set_failed(self, job_id: str, error: str) -> None:
        self.conn.execute(
            "UPDATE jobs SET status='failed', error=?, updated_at=? WHERE job_id=?",
            (error, _now(), job_id),
        )
        self.conn.commit()

    def set_status(self, job_id: str, status: str) -> None:
        """Set arbitrary status (e.g., 'partial' for cancelled jobs)."""
        self.conn.execute(
            "UPDATE jobs SET status=?, updated_at=? WHERE job_id=?",
            (status, _now(), job_id),
        )
        self.conn.commit()

    def append_event(self, job_id: str, seq: int, event: dict[str, Any]) -> None:
        """Append a progress event and update job counters."""
        payload = json.dumps(event)
        c = self.conn
        c.execute(
            "INSERT INTO job_events (job_id, seq, payload) VALUES (?, ?, ?)",
            (job_id, seq, payload),
        )

        # Update job-specific counters
        job = self.get_job(job_id)
        if not job:
            logger.warning(f"Job {job_id} not found when appending event")
            return

        job_type = job.get("job_type")
        updates = ["updated_at = ?"]
        values = [_now(), job_id]

        if job_type == "scraper":
            done_delta = 1 if event.get("task_done") else 0
            result_delta = event.get("new_results", 0)
            updates.extend(["done_tasks = done_tasks + ?", "result_count = result_count + ?"])
            values = [_now(), done_delta, result_delta, job_id]
        elif job_type == "enrichment":
            emails_delta = event.get("emails_found", 0)
            source_counts = event.get("source_counts", {})

            # 2026-11-11 RCA (production D): stage events (blitz prepass
            # chunks, TAM pages, verify results) were bumping the row
            # counter — jobs showed "506/500" / "6021/6000" while every row
            # was processed exactly once. Only ROW events carry an index;
            # count those. Verify jobs' per-email events also carry index
            # (verify_flow on_result), so their processed stays accurate.
            is_row_event = "index" in event
            updates = ["updated_at = ?", "emails_found = emails_found + ?"]
            values = [_now(), emails_delta]
            if is_row_event:
                updates.append("processed = processed + 1")

            # Update source-specific columns on jobs table
            if source_counts:
                col_map = {
                    "contacts_db": "emails_contacts_db",
                    "blitz": "emails_blitz",
                    "smartprospect": "emails_smartprospect",
                    "better_enrich": "emails_better_enrich",
                    "prospeo": "emails_prospeo",
                    "wizleads": "emails_wizleads",
                }
                for source, count in source_counts.items():
                    col = col_map.get(source)
                    if col:
                        updates.append(f"{col} = {col} + ?")
                        values.append(count)

            # Strict-title gate drops (2026-10-06): per-domain progress
            # events carry title_gate_dropped; accumulate into the jobs
            # column for the UI badge. Runs even when source_counts is
            # empty — a domain whose contacts were ALL dropped has no
            # email sources, and those drops are the whole point.
            title_gate_delta = event.get("title_gate_dropped", 0)
            if title_gate_delta:
                updates.append("title_gate_dropped = title_gate_dropped + ?")
                values.append(title_gate_delta)

            # Retained catch-all candidates (PR-1.2, 2026-11-11): same
            # accumulate-from-progress-event pattern as title_gate_dropped.
            catch_all_delta = event.get("catch_all_retained", 0)
            if catch_all_delta:
                updates.append("catch_all_retained = catch_all_retained + ?")
                values.append(catch_all_delta)

            values.append(job_id)

            # Record to enrichment_stats table for detailed tracking
            if source_counts:
                from enrichment import stats_store
                stats_store.EnrichmentStatsStore.record_stats(
                    job_id=job_id,
                    user_id=job.get("user_id"),
                    source_counts=source_counts,
                )

        c.execute(
            f"UPDATE jobs SET {','.join(updates)} WHERE job_id = ?",
            values,
        )
        c.commit()

    def get_job(self, job_id: str) -> Optional[dict[str, Any]]:
        row = self.conn.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        return dict(row) if row else None

    def delete_job(self, job_id: str) -> bool:
        """Delete a job by ID. Returns True if deleted, False if not found.

        Also removes the job's checkpoints (index + domain-keyed). Without
        this, deleting a chain member left orphan rows in both checkpoint
        tables; for ``job_checkpoints_domains`` that breaks the resume chain
        union — the deleted job's domains stayed "done" forever, but its
        partial CSV (the rows behind those domains) went away with the job,
        so a resume would skip domains whose output no longer exists.
        Best-effort: a missing table is tolerated (same as
        ``cleanup_checkpoints``), and a checkpoint failure never blocks the
        job deletion itself.
        """
        cursor = self.conn.execute("DELETE FROM jobs WHERE job_id=?", (job_id,))
        self.conn.commit()
        deleted = cursor.rowcount > 0
        if not deleted:
            return False
        for table in ("job_checkpoints", "job_checkpoints_domains"):
            try:
                self.conn.execute(f"DELETE FROM {table} WHERE job_id=?", (job_id,))
                self.conn.commit()
            except sqlite3.OperationalError:
                pass  # table absent on this DB — nothing to clean
            except Exception as del_err:
                logger.warning("delete_job(%s): %s cleanup failed: %s",
                               job_id, table, del_err)
        return True

    @staticmethod
    def _date_range_conditions(date_from: Optional[str], date_to: Optional[str]):
        """Build WHERE fragments + params for an inclusive [date_from, date_to]
        range over the ISO `created_at` column.

        Both bounds are day-granularity 'YYYY-MM-DD' (or any leading ISO prefix);
        ``date_to`` is inclusive of the *entire* day. ``created_at`` is stored as
        ISO-with-tz (e.g. ``2026-07-29T22:44:02.014001+00:00``), so a plain
        'YYYY-MM-DD' bound compares correctly as a string — the comparison is
        decided within the first 10 (date) characters regardless of the T/space
        separator or trailing time/offset.

        ``date_to`` is converted to an exclusive next-day bound (``created_at < ?``)
        so the whole last day matches. Malformed bounds are ignored (no condition
        added) rather than raising — keeps list/count defensive for direct callers.

        Returns (conditions, params); both empty when nothing parses.
        """
        conditions: list[str] = []
        params: list[str] = []
        if date_from:
            try:
                frm = datetime.strptime(str(date_from)[:10], "%Y-%m-%d")
                conditions.append("created_at >= ?")
                params.append(frm.strftime("%Y-%m-%d"))
            except ValueError:
                logger.debug("ignoring malformed date_from=%r", date_from)
        if date_to:
            try:
                # +1 day → exclusive upper bound captures the whole last day.
                nxt = datetime.strptime(str(date_to)[:10], "%Y-%m-%d") + timedelta(days=1)
                conditions.append("created_at < ?")
                params.append(nxt.strftime("%Y-%m-%d"))
            except ValueError:
                logger.debug("ignoring malformed date_to=%r", date_to)
        return conditions, params

    def list_jobs(
        self,
        user_id: Optional[str] = None,
        job_type: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
        status: Optional[str] = None,
        search: Optional[str] = None,
        date_from: Optional[str] = None,
        date_to: Optional[str] = None,
        source_type: Optional[str] = None,
        include_hidden: bool = False,
    ) -> list[dict[str, Any]]:
        """List jobs with optional filtering by user, job type, and status.

        Args:
            user_id: Filter by user ID
            job_type: Filter by job type ('scraper' or 'enrichment')
            limit: Maximum number of jobs to return
            offset: Number of jobs to skip (for pagination)
            status: Filter by job status (e.g. 'done', 'running', 'failed')
            search: Free-text search across filename/job_id/status
            date_from: Optional inclusive lower bound (YYYY-MM-DD) on created_at
            date_to: Optional inclusive upper bound (YYYY-MM-DD) on created_at
            include_hidden: If False, excludes jobs marked with hidden_from_ui=1
        """
        conditions = []
        params = []

        if user_id is not None:
            conditions.append("user_id = ?")
            params.append(user_id)

        if job_type is not None:
            conditions.append("job_type = ?")
            params.append(job_type)

        if status is not None:
            conditions.append("status = ?")
            params.append(status)

        if search:
            conditions.append("(original_filename LIKE ? OR filename LIKE ? OR job_id LIKE ? OR status LIKE ?)")
            params.extend([f"%{search}%", f"%{search}%", f"%{search}%", f"%{search}%"])

        dc, dp = self._date_range_conditions(date_from, date_to)
        conditions.extend(dc)
        params.extend(dp)

        if source_type:
            conditions.append("source_type = ?")
            params.append(source_type)

        # Always exclude hidden jobs unless explicitly requested
        if not include_hidden:
            conditions.append("(hidden_from_ui IS NULL OR hidden_from_ui = 0)")

        where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        params.append(limit)
        params.append(offset)

        rows = self.conn.execute(
            f"SELECT * FROM jobs {where_clause} ORDER BY created_at DESC LIMIT ? OFFSET ?",
            params,
        ).fetchall()
        return [dict(r) for r in rows]

    def count_jobs(
        self,
        user_id: Optional[str] = None,
        job_type: Optional[str] = None,
        status: Optional[str] = None,
        search: Optional[str] = None,
        date_from: Optional[str] = None,
        date_to: Optional[str] = None,
        source_type: Optional[str] = None,
        include_hidden: bool = False,
    ) -> int:
        """Count jobs matching the same filters as list_jobs (for pagination).

        Accepts the same date_from/date_to bounds as list_jobs so the page count
        and the returned page stay consistent under the date filter.
        """
        conditions = []
        params = []

        if user_id is not None:
            conditions.append("user_id = ?")
            params.append(user_id)

        if job_type is not None:
            conditions.append("job_type = ?")
            params.append(job_type)

        if status is not None:
            conditions.append("status = ?")
            params.append(status)

        if search:
            conditions.append("(original_filename LIKE ? OR filename LIKE ? OR job_id LIKE ? OR status LIKE ?)")
            params.extend([f"%{search}%", f"%{search}%", f"%{search}%", f"%{search}%"])

        dc, dp = self._date_range_conditions(date_from, date_to)
        conditions.extend(dc)
        params.extend(dp)

        if source_type:
            conditions.append("source_type = ?")
            params.append(source_type)

        if not include_hidden:
            conditions.append("(hidden_from_ui IS NULL OR hidden_from_ui = 0)")

        where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        row = self.conn.execute(
            f"SELECT COUNT(*) FROM jobs {where_clause}", params
        ).fetchone()
        return row[0] if row else 0

    def list_all_jobs_with_user(
        self, limit: int = 200, offset: int = 0
    ) -> list[dict[str, Any]]:
        """Admin-only: list all jobs joined with user email."""
        rows = self.conn.execute(
            """
            SELECT j.*, u.email AS user_email
            FROM jobs j
            LEFT JOIN users u ON j.user_id = u.user_id
            ORDER BY j.created_at DESC
            LIMIT ? OFFSET ?
            """,
            (limit, offset),
        ).fetchall()
        return [dict(r) for r in rows]

    def get_events_from(self, job_id: str, from_seq: int) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT payload FROM job_events WHERE job_id=? AND seq>=? ORDER BY seq",
            (job_id, from_seq),
        ).fetchall()
        return [json.loads(r["payload"]) for r in rows]

    def count_events(self, job_id: str) -> int:
        row = self.conn.execute(
            "SELECT COUNT(*) as n FROM job_events WHERE job_id=?", (job_id,)
        ).fetchone()
        return row["n"] if row else 0

    def get_stale_running_jobs(self) -> list[str]:
        """
        Jobs that were 'running' when the server last died — mark them abandoned on restart.

        Only considers jobs that have been running for more than 60 seconds to avoid
        false positives from jobs that were just created/restarted (which may still be
        initializing when a service restart happens).
        """
        rows = self.conn.execute(
            """SELECT job_id FROM jobs
               WHERE status IN ('running', 'queued')
               AND datetime(created_at) < datetime('now', '-60 seconds')"""
        ).fetchall()
        return [r["job_id"] for r in rows]

    def set_abandoned(self, job_id: str, error: str) -> None:
        """Mark a job as abandoned (server crashed/restarted while processing)."""
        self.conn.execute(
            "UPDATE jobs SET status='abandoned', error=?, updated_at=? WHERE job_id=?",
            (error, _now(), job_id),
        )
        self.conn.commit()

    def heartbeat(self, job_id: str) -> None:
        """Update heartbeat for running job. Used by background task every 30s."""
        self.conn.execute(
            "UPDATE jobs SET last_heartbeat=? WHERE job_id=?",
            (_now(), job_id),
        )
        self.conn.commit()

    def get_stale_running_jobs_by_heartbeat(self) -> list[str]:
        """
        Get running jobs whose heartbeat is older than 2 minutes.
        Only considers jobs that have been running for more than 2 minutes to avoid
        marking new jobs as stale when heartbeat isn't yet established.
        """
        rows = self.conn.execute(
            """SELECT job_id FROM jobs
               WHERE status IN ('running', 'queued')
               AND (datetime(last_heartbeat) IS NULL OR datetime(last_heartbeat) < datetime('now', '-2 minutes'))
               AND datetime(created_at) < datetime('now', '-3 minutes')"""
        ).fetchall()
        return [r["job_id"] for r in rows]

    def save_job_state(self, job_id: str, state_type: str) -> None:
        """Save job state (cancelled/active) to database for persistence across restarts."""
        self.conn.execute(
            "INSERT OR REPLACE INTO job_state (job_id, state, set_at) VALUES (?, ?, ?)",
            (job_id, state_type, _now()),
        )
        self.conn.commit()

    def remove_job_state(self, job_id: str) -> None:
        """Remove job state from persistence."""
        self.conn.execute("DELETE FROM job_state WHERE job_id=?", (job_id,))
        self.conn.commit()

    def restore_job_state(self) -> dict[str, set[str]]:
        """Restore all cancelled and active jobs from database."""
        result = {
            "cancelled": set(),
            "active": set()
        }

        for state_type in ("cancelled", "active"):
            rows = self.conn.execute(
                "SELECT job_id FROM job_state WHERE state=?",
                (state_type,)
            ).fetchall()
            result[state_type] = {r["job_id"] for r in rows}

        return result

    def set_cancelled(self, job_id: str) -> None:
        """Mark a job as cancelled by user. Stores cancellation time for tracking."""
        self.conn.execute(
            "UPDATE jobs SET status='cancelled', cancelled_at=?, updated_at=? WHERE job_id=?",
            (_now(), _now(), job_id),
        )
        self.conn.commit()

    def set_partial_output_path(self, job_id: str, path: str) -> None:
        """Persist the path to the in-progress output that was renamed to
        ``{job_id}_partial.csv`` when the job was abandoned or cancelled.
        Subsequent resume / download calls use this to surface a
        ``Download Partial`` button and to merge completed rows into a
        restarted job's output.
        """
        self.conn.execute(
            "UPDATE jobs SET partial_output_path=?, updated_at=? WHERE job_id=?",
            (path, _now(), job_id),
        )
        self.conn.commit()

    def get_partial_output_path(self, job_id: str) -> Optional[str]:
        """Return the saved partial-output path for a job, or ``None``."""
        row = self.conn.execute(
            "SELECT partial_output_path FROM jobs WHERE job_id=?",
            (job_id,),
        ).fetchone()
        if row and row["partial_output_path"]:
            return row["partial_output_path"]
        return None

    def get_checkpoint_count(self, job_id: str) -> int:
        """Count per-row checkpoints for an enrichment job.

        Used by the resume-info endpoint to surface "you can resume from
        row N" and by the UI to decide whether to render a Resume
        button. The default 0 makes the function safe to call on jobs
        that predate the per-row checkpoint feature — they'll be
        reported as having no resumable progress.
        """
        row = self.conn.execute(
            "SELECT COUNT(*) AS n FROM job_checkpoints WHERE job_id=?",
            (job_id,),
        ).fetchone()
        return row["n"] if row else 0

    def is_job_cancelled(self, job_id: str) -> bool:
        """Check if a job has been cancelled (database check for cross-worker compatibility)."""
        row = self.conn.execute(
            "SELECT status FROM jobs WHERE job_id=?", (job_id,)
        ).fetchone()
        if row:
            return row["status"] == "cancelled"
        return False

    def is_job_cancelled_or_abandoned(self, job_id: str) -> bool:
        """Check if a job has been cancelled or abandoned (for background task polling)."""
        row = self.conn.execute(
            "SELECT status FROM jobs WHERE job_id=?", (job_id,)
        ).fetchone()
        if row:
            return row["status"] in ("cancelled", "abandoned")
        return False

    def get_job_status(self, job_id: str) -> Optional[str]:
        """Get current job status from database."""
        row = self.conn.execute(
            "SELECT status FROM jobs WHERE job_id=?", (job_id,)
        ).fetchone()
        return row["status"] if row else None

    def get_child_jobs(self, parent_job_id: str) -> list[dict[str, Any]]:
        """Get all enrichment jobs that were chained from this scraper job."""
        rows = self.conn.execute(
            "SELECT * FROM jobs WHERE parent_job_id = ? ORDER BY created_at DESC",
            (parent_job_id,),
        ).fetchall()
        return [dict(r) for r in rows]

    def write_checkpoint(self, job_id: str, row_index: int) -> None:
        """
        Write a checkpoint for a processed row.

        Args:
            job_id: The job identifier
            row_index: The index of the processed row (0-based)
        """
        now = _now()
        self.conn.execute(
            "INSERT OR REPLACE INTO job_checkpoints (job_id, row_index, processed_at) VALUES (?, ?, ?)",
            (job_id, row_index, now),
        )
        self.conn.commit()

    def write_checkpoints_batch(self, job_id: str, indices: list[int]) -> None:
        """Write checkpoints for many processed row indices in one transaction.

        Idempotent (INSERT OR REPLACE on PRIMARY KEY (job_id, row_index)).
        Used by the incremental enrichment writer to checkpoint a whole batch
        (BATCH_SIZE rows) with a single commit instead of N.
        """
        if not indices:
            return
        now = _now()
        self.conn.executemany(
            "INSERT OR REPLACE INTO job_checkpoints (job_id, row_index, processed_at) VALUES (?, ?, ?)",
            [(job_id, i, now) for i in indices],
        )
        self.conn.commit()

    def get_processed_indices(self, job_id: str) -> set[int]:
        """
        Get all processed row indices for a job.

        Args:
            job_id: The job identifier

        Returns:
            Set of processed row indices
        """
        rows = self.conn.execute(
            "SELECT row_index FROM job_checkpoints WHERE job_id=? ORDER BY row_index",
            (job_id,),
        ).fetchall()
        return {row[0] for row in rows}

    def get_unprocessed_indices(self, total_rows: int, job_id: str) -> list[int]:
        """
        Get list of unprocessed row indices.

        Args:
            total_rows: Total number of rows in the input
            job_id: The job identifier

        Returns:
            List of unprocessed indices in ascending order
        """
        processed = self.get_processed_indices(job_id)
        return [i for i in range(total_rows) if i not in processed]

    def write_domain_checkpoints_batch(self, job_id: str, domains: list[str]) -> None:
        """Write domain checkpoints for many completed rows in one transaction.

        Domain-keyed complement to ``write_checkpoints_batch``: positional
        indices are only meaningful within the writing job's own deduped
        subset, while the domain survives re-expansion to the full file — so
        it is the only safe key for cross-generation resume filtering.
        Idempotent (INSERT OR REPLACE on PRIMARY KEY (job_id, domain)).
        Callers must pass pre-normalized domains; empty strings are skipped
        here as a defensive belt (rows without a usable domain have no
        domain identity to checkpoint — their index checkpoint still covers
        them within the same job's resume).
        """
        cleaned = sorted({d.strip() for d in domains if d and d.strip()})
        if not cleaned:
            return
        now = _now()
        self.conn.executemany(
            "INSERT OR REPLACE INTO job_checkpoints_domains (job_id, domain, processed_at) "
            "VALUES (?, ?, ?)",
            [(job_id, d, now) for d in cleaned],
        )
        self.conn.commit()

    def get_processed_domains(self, job_id: str) -> set[str]:
        """Return the set of checkpointed (done) domains for a job.

        Missing job / no domain checkpoints → empty set (pre-migration jobs
        simply have no domain progress to contribute).
        """
        try:
            rows = self.conn.execute(
                "SELECT domain FROM job_checkpoints_domains WHERE job_id=?",
                (job_id,),
            ).fetchall()
        except sqlite3.OperationalError:
            # Table not created yet (fresh test DB without init_db) — treat
            # as no domain checkpoints rather than crashing the resume path.
            return set()
        return {row[0] for row in rows}

    def count_domain_checkpoints(self, job_id: str) -> int:
        """Count domain checkpoints for a job (resume-info surface)."""
        try:
            row = self.conn.execute(
                "SELECT COUNT(*) AS n FROM job_checkpoints_domains WHERE job_id=?",
                (job_id,),
            ).fetchone()
        except sqlite3.OperationalError:
            return 0
        return row[0] if row else 0

    def increment_restart_count(self, job_id: str) -> int:
        """
        Increment the restart count for a job.

        Args:
            job_id: The job identifier

        Returns:
            The new restart count
        """
        self.conn.execute(
            "UPDATE jobs SET restart_count = restart_count + 1 WHERE job_id=?",
            (job_id,),
        )
        self.conn.commit()

        cursor = self.conn.execute(
            "SELECT restart_count FROM jobs WHERE job_id=?",
            (job_id,),
        )
        row = cursor.fetchone()
        return row[0] if row else 0

    def cleanup_checkpoints(self, job_id: str) -> int:
        """
        Remove all checkpoints for a job (used after job completion).

        Deletes both the positional index checkpoints and the domain-keyed
        checkpoints (the latter would otherwise grow without bound — done
        jobs never resume). Domain rows may legitimately be absent (LinkedIn
        flows, pre-migration jobs), so a missing table is tolerated.

        Args:
            job_id: The job identifier

        Returns:
            Number of checkpoints deleted (index + domain rows)
        """
        cursor = self.conn.execute(
            "DELETE FROM job_checkpoints WHERE job_id=?",
            (job_id,),
        )
        deleted = cursor.rowcount or 0
        try:
            domain_cursor = self.conn.execute(
                "DELETE FROM job_checkpoints_domains WHERE job_id=?",
                (job_id,),
            )
            deleted += domain_cursor.rowcount or 0
        except sqlite3.OperationalError:
            logger.debug("job_checkpoints_domains absent; skipped domain cleanup for %s", job_id)
        self.conn.commit()
        return deleted

    def prune_old_job_events(self, retention_days: int = 7, batch_size: int = 50000) -> int:
        """Delete job_events for non-running jobs older than retention_days,
        plus orphaned events (job row gone), in batches.

        job_events has no timestamp column, so we gate on jobs.created_at.
        Running/queued jobs' events are always kept (they drive the live SSE
        progress stream). Batched (LIMIT + commit per batch) so a large
        historical backlog doesn't hold one long write lock — each batch
        releases the lock between commits, letting other writers through."""
        cutoff = f"-{int(retention_days)} days"
        total = 0
        while True:
            cursor = self.conn.execute(
                """
                DELETE FROM job_events
                WHERE rowid IN (
                    SELECT rowid FROM job_events
                    WHERE job_id IN (
                        SELECT job_id FROM jobs
                        WHERE created_at < datetime('now', ?)
                          AND status NOT IN ('running', 'queued', 'pending', 'starting')
                    )
                       OR job_id NOT IN (SELECT job_id FROM jobs)
                    LIMIT ?
                )
                """,
                (cutoff, batch_size),
            )
            self.conn.commit()
            removed = cursor.rowcount
            total += removed
            if removed < batch_size:
                break
        return total

    def write_task_checkpoint(
        self,
        job_id: str,
        center_name: str,
        center_state: str,
        zoom: int,
        result_count: int = 0,
        quota_user_id: str | None = None,
        task_failed: bool = False,
        api_attempts: int = 1,
        windowed: bool = False,
    ) -> None:
        """Record a completed task checkpoint for scraper jobs.

        When ``quota_user_id`` is set (non-admin scraper runs), the usage
        settlement upserts join THIS transaction: checkpoint + quota ledger
        commit or roll back together (2026-12-04 audit — replaces the old
        batch-of-10 side-channel that lost up to 9 requests per crash and
        never attributed usage per job). ``task_failed`` distinguishes a
        completed task whose API call ultimately failed (still an attempt —
        the request was dispatched) from a successful one.

        Windowed mode (PR2): the daily counter was already bumped when the
        capacity window was claimed pre-dispatch (claim_quota_capacity), so
        settlement only advances the by-job row — ``api_attempts`` may exceed
        1 when the crawler retried the task (each retry is another upstream
        request and was charged separately).
        """
        now = _now()
        self.conn.execute(
            """
            INSERT OR REPLACE INTO task_checkpoints
            (job_id, center_name, center_state, zoom, completed_at, result_count)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (job_id, center_name, center_state, zoom, now, result_count)
        )

        # Update checkpoint_count on job
        self.conn.execute(
            "UPDATE jobs SET checkpoint_count = (SELECT COUNT(*) FROM task_checkpoints WHERE job_id = ?) WHERE job_id = ?",
            (job_id, job_id)
        )

        if quota_user_id:
            from shared.db import settle_quota_usage
            settle_quota_usage(
                self.conn,
                quota_user_id,
                job_id,
                attempts=max(1, api_attempts),
                tasks_completed=0 if task_failed else 1,
                tasks_failed=1 if task_failed else 0,
                daily_delta=0 if windowed else max(1, api_attempts),
            )
        self.conn.commit()

    def get_task_checkpoints(self, job_id: str) -> list[dict[str, Any]]:
        """Get all task checkpoints for a job."""
        rows = self.conn.execute(
            """
            SELECT center_name, center_state, zoom, completed_at, result_count
            FROM task_checkpoints
            WHERE job_id = ?
            ORDER BY completed_at
            """,
            (job_id,)
        ).fetchall()
        return [dict(r) for r in rows]

    def can_resume_job(self, job_id: str) -> bool:
        """Check if a job has checkpoints and can be resumed."""
        count = self.conn.execute(
            "SELECT COUNT(*) as n FROM task_checkpoints WHERE job_id = ?",
            (job_id,)
        ).fetchone()
        return count["n"] > 0 if count else False
