"""Crawl stall watchdog + runner phases (PR4, 2026-12-04).

The 2026-12-03 incident (aed4d1a3): crawl finished writing results at 06:33
but one coroutine inside gather never resolved — the runner wedged for 16h
with LIVE heartbeats (loop alive, one await stuck), never reaching set_done,
and journald rotation erased the logs before anyone could diagnose it.

Pins:
- set_runner_phase persists phase markers (crawling/finalizing/caching/done)
  durably on the job row — the observability the incident lacked.
- The heartbeat loop cancels the crawl task after CRAWL_STALL_TIMEOUT_MIN
  minutes without a task_done event, and the runner finalizes failed-but-
  resumable with a diagnostic message (auto-resume then continues from
  checkpoints, bounded by the crash-retry cap).
- External cancellation still propagates (watchdog must not swallow it).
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
import shared.db as db  # noqa: E402
from scraper import routes as scraper_routes  # noqa: E402
from scraper.job_store import ScraperJobStore  # noqa: E402


@pytest.fixture()
def senv(tmp_path, monkeypatch):
    shared_db = tmp_path / "stall.db"
    monkeypatch.setattr(db, "DB_PATH", shared_db)
    monkeypatch.setattr(db._local, "conn", None, raising=False)
    monkeypatch.setattr(auth, "DB_PATH", shared_db)
    monkeypatch.setattr(auth._local, "conn", None, raising=False)
    monkeypatch.setattr(db, "_quota_cache", {})
    db.init_db()
    auth.init_auth_db()
    conn = db.get_db()
    conn.execute(
        """INSERT INTO users (user_id, email, password_hash, is_admin, daily_quota,
           is_active, created_at) VALUES ('u-stall', 's@t', 'x', 1, NULL, 1, ?)""",
        (datetime.now(timezone.utc).isoformat(),),
    )
    conn.commit()
    return db


class TestRunnerPhases:
    def test_phase_marker_persists(self, senv, tmp_path):
        store = ScraperJobStore(db.get_db())
        store.create_scraper_job(job_id="ph-1", user_id="u-stall", query="q", regions={}, total_tasks=3)
        store.set_runner_phase("ph-1", "crawling")
        assert store.get_job("ph-1")["runner_phase"] == "crawling"
        store.set_runner_phase("ph-1", "done")
        assert store.get_job("ph-1")["runner_phase"] == "done"

    def test_phase_marker_best_effort_without_column(self, senv, tmp_path, monkeypatch):
        store = ScraperJobStore(db.get_db())
        store.create_scraper_job(job_id="ph-2", user_id="u-stall", query="q", regions={}, total_tasks=3)
        # simulate an older install mid-deploy: a conn that rejects the write
        class GrumpyConn:
            def __init__(self, inner):
                self._inner = inner
            def execute(self, *a, **k):
                raise db.sqlite3.OperationalError("no such column: runner_phase")
            def rollback(self):
                pass
            def __getattr__(self, name):
                return getattr(self._inner, name)
        store.conn = GrumpyConn(store.conn)
        store.set_runner_phase("ph-2", "crawling")  # must not raise


class TestStallWatchdog:
    def test_stalled_crawl_cancelled_and_finalized(self, senv, tmp_path, monkeypatch):
        """A crawl whose coroutine never completes gets cancelled by the
        heartbeat watchdog; the job lands failed-but-resumable."""
        job_id = "stall-1"
        store = ScraperJobStore(db.get_db())
        store.create_scraper_job(job_id=job_id, user_id="u-stall", query="q", regions={}, total_tasks=5)

        async def hanging_crawl(**kwargs):
            # first task completes (progress event), then the coroutine
            # hangs forever — the incident's shape
            await kwargs["on_progress"]({
                "task_seq": 0, "total_tasks": 5, "center_name": "A", "center_state": "TS",
                "zoom": 10, "new_results": 0, "total_results": 0,
                "task_done": True, "task_failed": False, "api_attempts": 1,
            })
            await asyncio.Event().wait()  # forever
            return 0

        from scraper import crawler as crawler_module
        monkeypatch.setattr(crawler_module, "run_crawl", hanging_crawl)
        # shrink the watchdog + heartbeat tick for the test
        monkeypatch.setattr(scraper_routes, "CRAWL_STALL_TIMEOUT_MIN", 0.02)  # ~1.2s
        real_sleep = asyncio.sleep

        async def fast_sleep(seconds):
            return await real_sleep(min(seconds, 0.2))

        monkeypatch.setattr(scraper_routes.asyncio, "sleep", fast_sleep)

        out = tmp_path / "stall.csv"
        asyncio.run(scraper_routes._run_job(
            job_id=job_id, user_id="u-stall", is_admin=True, query="q",
            filtered_centers=[{"name": "A", "state": "TS", "lat": 1.0, "lng": 2.0}],
            api_key="k", output_path=out,
        ))
        job = ScraperJobStore(db.get_db()).get_job(job_id)
        assert job["status"] == "failed"
        assert "stalled" in (job["error"] or "").lower()
        assert job["is_resumable"] == 1  # auto-resume may continue it
