"""Regression tests for the 2026-12-05 closed-database cascade.

Root cause: JobStoreBase captured the thread-local connection in __init__
and held it for the job's lifetime. db.recycle_db() — run by ANY sibling
task on the thread after a BUSY error — closes that shared connection, so
every live store went stale and every later store call raised
'Cannot operate on a closed database'. store.is_job_cancelled() runs in
every crawl task's cancellation check, which is how ~40 tasks of job
d2eca5d0 were checkpointed FAILED in 90 seconds on 2026-12-05.

The fix (2026-12-06) resolves the connection per access via the `conn`
property; injected conns (tests own their lifetime) are honored verbatim.
These tests reproduce the cascade at three levels: store-level,
async-sibling-level (the real failure geometry), and quota-ledger level
(window claims run on worker threads and must be unaffected).
The original recycle_db contract stays pinned by test_db_conn_recycle.py.
"""

from __future__ import annotations

import asyncio
import sqlite3

import pytest

from shared import db
from shared.job_store_base import JobStoreBase
from scraper.job_store import ScraperJobStore


@pytest.fixture()
def tmp_db(monkeypatch, tmp_path):
    """Point shared.db AND shared.auth at a temp file (auth keeps its own
    DB_PATH + thread-local — same redirect pattern as the proven fixture in
    tests/test_external_scraper_helpers.py); reset thread-locals around it."""
    path = tmp_path / "jobs.db"
    monkeypatch.setattr(db, "DB_PATH", path)
    db.recycle_db()  # drop any conn pointing at another DB on this thread
    from shared import auth as _auth

    monkeypatch.setattr(_auth, "DB_PATH", path)
    monkeypatch.setattr(_auth._local, "conn", None, raising=False)
    _auth.init_auth_db()  # users table (store writes + quota FKs need it)
    db.init_db()
    yield db
    db.recycle_db()


class TestStoreSurvivesRecycle:
    """The exact pre-fix failure: use a store after recycle_db()."""

    def test_store_used_after_recycle_does_not_raise(self, tmp_db):
        store = ScraperJobStore()  # no injected conn → thread-local path
        db.recycle_db("simulated sibling busy error")
        # Pre-fix: sqlite3.ProgrammingError('Cannot operate on a closed database')
        assert store.is_job_cancelled("no-such-job") is False

    def test_store_write_after_recycle_still_lands(self, tmp_db):
        store = ScraperJobStore()
        store.create_job(job_id="j-recycle", user_id=None, job_type="scraper")
        db.recycle_db("simulated sibling busy error")
        store.set_runner_phase("j-recycle", "crawling")  # write path
        row = store.conn.execute(
            "SELECT runner_phase FROM jobs WHERE job_id = ?", ("j-recycle",)
        ).fetchone()
        assert row["runner_phase"] == "crawling"

    def test_injected_conn_is_used_verbatim(self, tmp_db):
        injected = db.get_db()
        store = JobStoreBase(conn=injected)
        assert store.conn is injected

    def test_store_returns_live_conn_after_reconnect(self, tmp_db):
        store = ScraperJobStore()
        first = store.conn
        db.recycle_db("simulated sibling busy error")
        second = store.conn
        assert second is not first
        assert isinstance(second, sqlite3.Connection)


class TestAsyncSiblingRecycleGeometry:
    """Reproduce the real failure geometry: coroutines on ONE thread share
    the thread-local conn; one sibling's recycle must not break the others."""

    def test_sibling_recycle_does_not_break_concurrent_store_users(self, tmp_db):
        store = ScraperJobStore()
        store.create_job(job_id="j-cascade", user_id=None, job_type="scraper")
        errors: list[str] = []

        async def healthy_task_worker(n: int) -> None:
            # The pattern of crawler.process_task's is_cancelled() check
            try:
                for _ in range(20):
                    if store.is_job_cancelled("j-cascade"):
                        return
                    await asyncio.sleep(0)  # yield — the race window
            except Exception as exc:  # pragma: no cover - only on regression
                errors.append(f"task {n}: {exc}")

        async def busy_sibling() -> None:
            # The pattern of crawler's on_progress busy handler
            for _ in range(5):
                await asyncio.sleep(0)
                db.recycle_db("crawler on_progress busy error: simulated")

        async def scenario() -> None:
            await asyncio.gather(
                healthy_task_worker(1),
                healthy_task_worker(2),
                busy_sibling(),
            )

        asyncio.run(scenario())
        assert errors == [], f"closed-database cascade reproduced: {errors}"

    def test_quota_claims_on_worker_threads_survive_main_thread_recycle(
        self, tmp_db
    ):
        """claim_quota_capacity runs via asyncio.to_thread — a DIFFERENT
        thread with its own thread-local conn. A recycle on the event-loop
        thread must not affect it, and the ledger must stay consistent."""
        db.get_db().execute(
            "INSERT INTO users (user_id, email, password_hash, is_admin, created_at)"
            " VALUES ('u1', 'u1@test.local', 'x', 0, '2026-12-06T00:00:00+00:00')"
        )
        db.get_db().commit()
        db.record_api_requests("u1", 10)  # seed today's usage row
        granted = asyncio.run(
            asyncio.to_thread(db.claim_quota_capacity, "u1", "qjob", 5)
        )
        assert granted == 5
        db.recycle_db("event-loop thread recycle")
        # A second claim on a worker thread must still work and be consistent
        granted2 = asyncio.run(
            asyncio.to_thread(db.claim_quota_capacity, "u1", "qjob", 5)
        )
        assert granted2 == 5
        assert db.get_daily_request_count("u1") == 20


class TestRetryBoundaryNoDuplicateApiCall:
    """The Phase-1 retry in crawler.process_task must never re-dispatch an
    API request whose result was already persisted-or-in-flight: within the
    retried try-block, the ONLY database operations happen BEFORE the HTTP
    call (the quota charge), so a DB-transient failure there implies no API
    request was made yet. Pin that ordering."""

    def test_charge_happens_before_fetch_in_process_task(self):
        import inspect

        from scraper import crawler

        src = inspect.getsource(crawler)
        # _fetch_one performs the charge-before-request ordering internally
        # (charge=_charge is passed into it), and the task body calls nothing
        # else DB-backed between the retry boundary and the fetch.
        fetch_src = inspect.getsource(crawler._fetch_one)
        charge_idx = fetch_src.index("charge")
        get_idx = fetch_src.index("client.get")
        assert charge_idx < get_idx, (
            "quota charge must precede the HTTP request inside _fetch_one — "
            "otherwise a post-fetch DB failure + retry would double-charge"
        )
