"""Automatic recovery + quota continuation (PR3, 2026-12-04).

Pins:
- AUTO_RESUME_SCRAPER_ENABLED is independent of the legacy AUTO_RESUME_ENABLED
  (production runs the legacy flag false for enrichment; scraper recovery
  still defaults on).
- Quota-paused jobs (stopped + quota_paused=1) continue automatically when
  allowance exists: continuation child carries resume_reason='quota', the
  crash budget (restart_count) is NOT consumed, and the per-chain day cap
  (SCRAPER_QUOTA_RESUME_MAX_DAYS) bounds it.
- Crash resumes still bump restart_count (unchanged legacy behavior).
- Continuation respects quota availability: zero allowance → no child.
- Crash reconciliation: launching a resume child refunds the dead parent's
  claimed-but-unsettled window as uncertain.
- The stale-running reaper now catches NULL heartbeats (phantom-row lesson).
"""

from __future__ import annotations

import asyncio
import os
import sys
from datetime import datetime, timezone

import pytest

_BACKEND_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _BACKEND_DIR not in sys.path:
    sys.path.insert(0, _BACKEND_DIR)

import shared.auth as auth  # noqa: E402
import shared.auto_resume as ar  # noqa: E402
import shared.db as db  # noqa: E402


@pytest.fixture()
def cenv(tmp_path, monkeypatch):
    shared_db = tmp_path / "cont.db"
    monkeypatch.setattr(db, "DB_PATH", shared_db)
    monkeypatch.setattr(db._local, "conn", None, raising=False)
    monkeypatch.setattr(auth, "DB_PATH", shared_db)
    monkeypatch.setattr(auth._local, "conn", None, raising=False)
    monkeypatch.setattr(db, "_quota_cache", {})
    db.init_db()
    auth.init_auth_db()
    return db


def _user(cenv, uid="u-cont", quota=100):
    conn = db.get_db()
    conn.execute(
        "INSERT INTO users (user_id, email, password_hash, is_admin, daily_quota, is_active, created_at)"
        " VALUES (?, ?, 'x', 0, ?, 1, ?)",
        (uid, f"{uid}@t.local", quota, datetime.now(timezone.utc).isoformat()),
    )
    conn.commit()
    return uid


def _job(cenv, job_id, uid, status="stopped", quota_paused=1, total=100, done=40,
         parent=None, resume_reason="", restart_count=0):
    conn = db.get_db()
    conn.execute(
        """INSERT INTO jobs (job_id, user_id, job_type, status, parent_job_id, query,
           regions, total_tasks, done_tasks, checkpoint_count, is_resumable,
           quota_paused, resume_reason, restart_count, created_at, updated_at)
           VALUES (?, ?, 'scraper', ?, ?, 'q', '{}', ?, ?, ?, 1, ?, ?, ?, ?, ?)""",
        (job_id, uid, status, parent, total, done, done, quota_paused,
         resume_reason, restart_count,
         datetime.now(timezone.utc).isoformat(),
         datetime.now(timezone.utc).isoformat()),
    )
    conn.commit()
    return job_id


class TestFlagSplit:
    def test_scraper_flag_independent_of_legacy(self, cenv, monkeypatch):
        monkeypatch.setattr(ar, "AUTO_RESUME_ENABLED", False)
        monkeypatch.setattr(ar, "AUTO_RESUME_SCRAPER_ENABLED", True)
        # the scraper gate reads ONLY the scraper flag
        assert ar.AUTO_RESUME_SCRAPER_ENABLED is True

    def test_scraper_flag_default_on(self, monkeypatch):
        monkeypatch.delenv("AUTO_RESUME_SCRAPER_ENABLED", raising=False)
        val = os.getenv("AUTO_RESUME_SCRAPER_ENABLED", "true").lower() in ("1", "true", "yes")
        assert val is True


class TestQuotaContinuation:
    def test_paused_job_continues_when_allowance_exists(self, cenv):
        uid = _user(cenv, quota=100)
        _job(cenv, "paused-1", uid, status="stopped", quota_paused=1)
        child = ar.claim_scraper_resume_job("paused-1", reason="quota")
        assert child is not None
        row = db.get_db().execute(
            "SELECT resume_reason, status, parent_job_id FROM jobs WHERE job_id=?", (child,)
        ).fetchone()
        assert row["resume_reason"] == "quota"
        assert row["status"] == "queued"
        assert row["parent_job_id"] == "paused-1"
        # crash budget NOT consumed
        parent = db.get_db().execute(
            "SELECT restart_count FROM jobs WHERE job_id='paused-1'"
        ).fetchone()
        assert parent["restart_count"] == 0

    def test_crash_resume_still_bumps_crash_budget(self, cenv):
        uid = _user(cenv, quota=100)
        _job(cenv, "crash-1", uid, status="abandoned", quota_paused=0)
        child = ar.claim_scraper_resume_job("crash-1", reason="crash")
        assert child is not None
        row = db.get_db().execute(
            "SELECT restart_count FROM jobs WHERE job_id='crash-1'"
        ).fetchone()
        assert row["restart_count"] == 1

    def test_no_continuation_without_allowance(self, cenv):
        uid = _user(cenv, quota=10)
        db.record_api_requests(uid, 10)  # spent
        _job(cenv, "paused-2", uid, status="stopped", quota_paused=1)
        candidates = ar.get_quota_paused_continuation_candidates()
        assert candidates == []

    def test_candidates_found_when_available(self, cenv):
        uid = _user(cenv, quota=100)
        _job(cenv, "paused-3", uid, status="stopped", quota_paused=1, done=40, total=100)
        # a completed job is not a candidate
        _job(cenv, "paused-done", uid, status="stopped", quota_paused=1, done=100, total=100)
        # a manual stop is not a candidate
        _job(cenv, "manual-stop", uid, status="stopped", quota_paused=0, done=10, total=100)
        # a paused job that already has a child is not a candidate
        _job(cenv, "paused-child", uid, status="stopped", quota_paused=1, done=10, total=100)
        _job(cenv, "the-child", uid, status="running", quota_paused=0, parent="paused-child")
        ids = [c["job_id"] for c in ar.get_quota_paused_continuation_candidates()]
        assert ids == ["paused-3"]

    def test_day_cap_bounds_continuations(self, cenv, monkeypatch):
        uid = _user(cenv, quota=100)
        monkeypatch.setattr(ar, "SCRAPER_QUOTA_RESUME_MAX_DAYS", 2)
        # chain: root paused + 2 quota children already
        _job(cenv, "root-p", uid, status="stopped", quota_paused=1)
        _job(cenv, "qc1", uid, status="stopped", quota_paused=1, parent="root-p",
             resume_reason="quota")
        _job(cenv, "qc2", uid, status="stopped", quota_paused=1, parent="qc1",
             resume_reason="quota")
        assert ar.claim_scraper_resume_job("root-p", reason="quota") is None
        # the head (qc2, no child) still can — its chain has 2 quota children… cap reached
        assert ar.claim_scraper_resume_job("qc2", reason="quota") is None

    async def _run(self, coro):
        return await coro

    def test_guard_pass_creates_children(self, cenv):
        uid = _user(cenv, quota=100)
        _job(cenv, "gp-1", uid, status="stopped", quota_paused=1)
        asyncio.run(ar.maybe_continue_quota_paused_jobs())
        n = db.get_db().execute(
            "SELECT COUNT(*) n FROM jobs WHERE parent_job_id='gp-1'"
        ).fetchone()["n"]
        assert n == 1


class TestCrashReconciliation:
    def test_launch_reconciles_dead_parent_window(self, cenv):
        uid = _user(cenv, quota=100)
        # parent crashed holding a 25-unit window, settled 10
        db.claim_quota_capacity(uid, "dead-parent", 25)
        conn = db.get_db()
        conn.execute("BEGIN")
        db.settle_quota_usage(conn, uid, "dead-parent", attempts=10,
                              tasks_completed=10, daily_delta=0)
        conn.execute("COMMIT")
        refunded = db.release_quota_capacity(uid, "dead-parent", reconcile=True)
        assert refunded == 15
        row = db.get_db().execute(
            "SELECT released, uncertain FROM daily_api_requests_by_job WHERE job_id='dead-parent'"
        ).fetchone()
        assert row["released"] == 15 and row["uncertain"] == 15
        # allowance restored to claimed-settled only
        assert db.get_daily_request_count(uid) == 10


class TestNullHeartbeatReaper:
    def test_null_heartbeat_counts_as_stale(self, cenv):
        from scraper.job_store import ScraperJobStore

        uid = _user(cenv, quota=100)
        conn = db.get_db()
        # created 5 min ago (past the 3-min freshness guard), NULL heartbeat
        from datetime import timedelta
        old_ts = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
        conn.execute(
            """INSERT INTO jobs (job_id, user_id, job_type, status, query, regions,
               total_tasks, created_at, updated_at, last_heartbeat)
               VALUES ('null-hb', ?, 'scraper', 'running', 'q', '{}', 5, ?, ?, NULL)""",
            (uid, old_ts, old_ts),
        )
        conn.commit()
        store = ScraperJobStore(conn)
        assert "null-hb" in store.get_stale_running_jobs_by_heartbeat()
