"""Quota capacity windows + admission semantics (PR2, 2026-12-04).

Pins:
- claim_quota_capacity never exceeds the daily allowance; concurrent claims
  from two connections can't collectively overshoot (BEGIN IMMEDIATE).
- release refunds the unused claimed tail; reconcile marks it uncertain.
- Windowed settlement (checkpoint path) moves by-job counters only — the
  daily row was already bumped at claim time.
- QuotaGate lifecycle: acquire→settle→release arithmetic.
- crawler: exhausted gate → unstarted tasks skipped silently (no event, no
  checkpoint), QuotaPausedError raised after drain, partial CSV durable.
- Dispatcher claim: queued jobs of users with zero allowance are skipped;
  admins always claimable.
"""

from __future__ import annotations

import asyncio
import os
import sys
import threading
from datetime import datetime, timezone
from pathlib import Path

import pytest

_BACKEND_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _BACKEND_DIR not in sys.path:
    sys.path.insert(0, _BACKEND_DIR)

import shared.auth as auth  # noqa: E402
import shared.db as db  # noqa: E402
from scraper import crawler as crawler_module  # noqa: E402
from scraper.job_store import ScraperJobStore  # noqa: E402


@pytest.fixture()
def qenv(tmp_path, monkeypatch):
    shared_db = tmp_path / "qwin.db"
    monkeypatch.setattr(db, "DB_PATH", shared_db)
    monkeypatch.setattr(db._local, "conn", None, raising=False)
    monkeypatch.setattr(auth, "DB_PATH", shared_db)
    monkeypatch.setattr(auth._local, "conn", None, raising=False)
    monkeypatch.setattr(db, "_quota_cache", {})
    db.init_db()
    auth.init_auth_db()
    conn = db.get_db()
    existing = {r["name"] for r in conn.execute("PRAGMA table_info(jobs)")}
    for col, ddl in (
        ("is_resumable", "INTEGER DEFAULT 1"),
        ("restart_count", "INTEGER DEFAULT 0"),
        ("checkpoint_count", "INTEGER DEFAULT 0"),
        ("display_name", "TEXT"),
    ):
        if col not in existing:
            conn.execute(f"ALTER TABLE jobs ADD COLUMN {col} {ddl}")
    conn.execute(
        """CREATE TABLE IF NOT EXISTS task_checkpoints (
            job_id TEXT, center_name TEXT, center_state TEXT, zoom INTEGER,
            result_count INTEGER, completed_at TEXT, checkpoint_time TEXT,
            PRIMARY KEY (job_id, center_name, center_state, zoom))"""
    )
    conn.commit()
    return db


def _user(qenv, uid="u-win", quota=100):
    conn = db.get_db()
    conn.execute(
        "INSERT INTO users (user_id, email, password_hash, is_admin, daily_quota, is_active, created_at)"
        " VALUES (?, ?, 'x', 0, ?, 1, ?)",
        (uid, f"{uid}@t.local", quota, datetime.now(timezone.utc).isoformat()),
    )
    conn.commit()
    return uid


class TestClaimCapacity:
    def test_claim_respects_allowance(self, qenv):
        uid = _user(qenv, quota=100)
        assert db.claim_quota_capacity(uid, "j1", 60) == 60
        assert db.claim_quota_capacity(uid, "j1", 60) == 40
        assert db.claim_quota_capacity(uid, "j1", 1) == 0  # exhausted
        assert db.get_daily_request_count(uid) == 100

    def test_claim_books_both_ledgers(self, qenv):
        uid = _user(qenv, quota=100)
        db.claim_quota_capacity(uid, "jx", 30)
        row = db.get_db().execute(
            "SELECT claimed, attempts FROM daily_api_requests_by_job WHERE job_id='jx'"
        ).fetchone()
        # claims carry the daily counter (consumed=30) but by-job `attempts`
        # stays 0 until real task outcomes settle — that split is what makes
        # release math exact.
        assert row["claimed"] == 30 and row["attempts"] == 0
        assert db.get_daily_request_count(uid) == 30

    def test_concurrent_claims_cannot_overshoot(self, qenv):
        uid = _user(qenv, quota=500)
        granted = {"total": 0}
        lock = threading.Lock()

        # Two connections hammering claims concurrently (two workers)
        conn2 = db.sqlite3.connect(str(db.DB_PATH), timeout=30)
        conn2.row_factory = db.sqlite3.Row
        monkey2 = {"conn": conn2}
        orig_get_db = db.get_db

        def claim_n(n, use_conn2=False):
            got = 0
            for _ in range(n):
                if use_conn2:
                    # claim on the second connection
                    conn2.execute("BEGIN IMMEDIATE")
                    row = conn2.execute(
                        "SELECT request_count FROM daily_api_requests WHERE user_id=? AND date=?",
                        (uid, db._today_date()),
                    ).fetchone()
                    used = int(row["request_count"]) if row else 0
                    avail = 500 - used
                    g = min(50, max(0, avail))
                    if g:
                        conn2.execute(
                            "INSERT INTO daily_api_requests (user_id, date, request_count) VALUES (?,?,?)"
                            " ON CONFLICT(user_id, date) DO UPDATE SET request_count = request_count + ?",
                            (uid, db._today_date(), g, g),
                        )
                    conn2.execute("COMMIT")
                else:
                    g = db.claim_quota_capacity(uid, "jc", 50)
                got += g
            return got

        # sanity: db-level claims alone respect the cap under threads
        results = []
        def worker():
            results.append(claim_n(6))
        threads = [threading.Thread(target=worker) for _ in range(3)]
        for t in threads: t.start()
        for t in threads: t.join()
        assert sum(results) <= 500
        assert db.get_daily_request_count(uid) <= 500
        conn2.close()

    def test_claim_zero_requested(self, qenv):
        uid = _user(qenv, quota=100)
        assert db.claim_quota_capacity(uid, "j0", 0) == 0


class TestReleaseAndReconcile:
    def test_clean_release_refunds_unused(self, qenv):
        uid = _user(qenv, quota=100)
        db.claim_quota_capacity(uid, "jr", 25)
        # settle 10 of them at task outcomes (windowed: by-job only)
        conn = db.get_db()
        conn.execute("BEGIN")
        db.settle_quota_usage(conn, uid, "jr", attempts=10, tasks_completed=10, daily_delta=0)
        conn.execute("COMMIT")
        assert db.release_quota_capacity(uid, "jr") == 15
        assert db.get_daily_request_count(uid) == 10  # 25 claimed − 15 refunded

    def test_reconcile_marks_uncertain(self, qenv):
        uid = _user(qenv, quota=100)
        db.claim_quota_capacity(uid, "jk", 25)
        conn = db.get_db()
        conn.execute("BEGIN")
        db.settle_quota_usage(conn, uid, "jk", attempts=5, tasks_completed=5, daily_delta=0)
        conn.execute("COMMIT")
        assert db.release_quota_capacity(uid, "jk", reconcile=True) == 20
        row = db.get_db().execute(
            "SELECT released, uncertain FROM daily_api_requests_by_job WHERE job_id='jk'"
        ).fetchone()
        assert row["released"] == 20 and row["uncertain"] == 20
        assert db.get_daily_request_count(uid) == 5

    def test_release_is_idempotent(self, qenv):
        uid = _user(qenv, quota=100)
        db.claim_quota_capacity(uid, "jri", 25)
        assert db.release_quota_capacity(uid, "jri") == 25
        assert db.release_quota_capacity(uid, "jri") == 0


class TestWindowedSettlement:
    def test_windowed_settlement_skips_daily(self, qenv):
        uid = _user(qenv, quota=100)
        db.claim_quota_capacity(uid, "jw", 25)
        store = ScraperJobStore(db.get_db())
        store.create_scraper_job(job_id="jw", user_id=uid, query="q", regions={}, total_tasks=5)
        store.write_task_checkpoint(
            "jw", "C", "TS", 10, 3, quota_user_id=uid, api_attempts=2, windowed=True
        )
        # daily stays at the claimed 25 — not 27
        assert db.get_daily_request_count(uid) == 25
        row = db.get_db().execute(
            "SELECT attempts, tasks_completed FROM daily_api_requests_by_job WHERE job_id='jw'"
        ).fetchone()
        assert row["attempts"] == 2 and row["tasks_completed"] == 1

    def test_non_windowed_settlement_bumps_daily(self, qenv):
        uid = _user(qenv, quota=100)
        store = ScraperJobStore(db.get_db())
        store.create_scraper_job(job_id="jnw", user_id=uid, query="q", regions={}, total_tasks=5)
        store.write_task_checkpoint("jnw", "C", "TS", 10, 3, quota_user_id=uid, api_attempts=1)
        assert db.get_daily_request_count(uid) == 1


class TestQuotaGateLifecycle:
    def _settle_via_checkpoint(self, uid, job_id, n, zoom_start=10):
        """Mirror the production settle path (checkpoint txn, windowed)."""
        store = ScraperJobStore(db.get_db())
        for i in range(n):
            store.write_task_checkpoint(
                job_id, "C", "TS", zoom_start + i, 0,
                quota_user_id=uid, task_failed=False, api_attempts=1, windowed=True,
            )

    def test_acquire_settle_release(self, qenv):
        from scraper.quota_gate import QuotaGate

        uid = _user(qenv, quota=10)
        gate = QuotaGate(uid, "jg", window=5)
        store = ScraperJobStore(db.get_db())
        store.create_scraper_job(job_id="jg", user_id=uid, query="q", regions={}, total_tasks=10)

        async def scenario():
            assert await gate.acquire(1)
            assert await gate.acquire(1)
            gate.settle_snapshot(2)
            assert gate.claimed_total == 5   # window refilled once
            assert gate.settled_total == 2
            # drain to exhaustion
            for _ in range(8):
                assert await gate.acquire(1)
            gate.settle_snapshot(8)
            assert not await gate.acquire(1)   # allowance spent
            assert gate.exhausted
            return await gate.release()

        self._settle_via_checkpoint(uid, "jg", 10)
        refunded = asyncio.run(scenario())
        # claimed 10 total (two windows), 10 checkpoint-settled → nothing to refund
        assert refunded == 0
        assert db.get_daily_request_count(uid) == 10

    def test_partial_release_after_pause(self, qenv):
        from scraper.quota_gate import QuotaGate

        uid = _user(qenv, quota=10)
        gate = QuotaGate(uid, "jgp", window=5)
        store = ScraperJobStore(db.get_db())
        store.create_scraper_job(job_id="jgp", user_id=uid, query="q", regions={}, total_tasks=5)

        async def scenario():
            await gate.acquire(3)
            gate.settle_snapshot(3)
            return await gate.release()

        self._settle_via_checkpoint(uid, "jgp", 3)
        refunded = asyncio.run(scenario())
        assert refunded == 2   # window of 5 claimed, 3 settled
        assert db.get_daily_request_count(uid) == 3


class TestCrawlerQuotaPause:
    def _center(self, name="C"):
        return {"name": name, "state": "TS", "lat": 1.0, "lng": 2.0}

    def test_exhaustion_skips_remaining_tasks_and_raises(self, qenv, tmp_path, monkeypatch):
        from scraper.quota_gate import QuotaGate

        uid = _user(qenv, quota=2)
        events = []
        fetches = {"n": 0}

        async def fake_fetch_one(client, query, center, zoom, semaphore,
                                 cancelled_jobs=None, job_id=None, charge=None):
            assert charge is not None  # gate present → every attempt charges
            if not await charge(1):
                raise crawler_module.QuotaPausedError("paused")
            fetches["n"] += 1
            # scraper.tech-shaped item (flatten_item wants latitude/longitude
            # near the center, not a Google geometry envelope)
            return [{"name": f"B{fetches['n']}", "latitude": 1.0, "longitude": 2.0}]

        async def on_progress(event):
            events.append(event)

        monkeypatch.setattr("scraper.crawler._fetch_one", fake_fetch_one)

        # gate with window=1 → after 2 acquires the allowance is spent
        gate = QuotaGate(uid, "jpause", window=1)

        with pytest.raises(Exception) as exc_info:
            asyncio.run(crawler_run(
                tmp_path, on_progress, gate,
                centers=[self._center(str(i)) for i in range(5)],
            ))
        assert "allowance exhausted" in str(exc_info.value)
        # only the 2 allowance-funded tasks dispatched + emitted events
        assert fetches["n"] == 2
        done = [e for e in events if e.get("task_done")]
        assert len(done) == 2
        # every dispatched result survived in the partial CSV
        rows_written = sum(e.get("new_results", 0) for e in done)
        lines = (tmp_path / "out.csv").read_text().strip().splitlines()
        assert len(lines) == 1 + rows_written  # header + surviving rows

    def test_no_gate_unchanged_behavior(self, qenv, tmp_path, monkeypatch):
        events = []
        fetches = {"n": 0}

        async def fake_fetch_one(client, query, center, zoom, semaphore,
                                 cancelled_jobs=None, job_id=None, charge=None):
            assert charge is None  # window-less path never charges
            fetches["n"] += 1
            return []

        async def on_progress(event):
            events.append(event)

        monkeypatch.setattr("scraper.crawler._fetch_one", fake_fetch_one)
        total = asyncio.run(crawler_run(tmp_path, on_progress, None, centers=[self._center("A")]))
        assert total == 0 and fetches["n"] == 3  # 1 center × 3 zooms
        assert all(e.get("api_attempts") == 1 for e in events)  # window-less default


def crawler_run(tmp_path, on_progress, gate, centers):
    from scraper import crawler as crawler_module
    return crawler_module.run_crawl(
        job_id="j-crawl-test",
        query="dentist",
        centers=centers,
        api_key="key",
        output_path=tmp_path / "out.csv",
        on_progress=on_progress,
        quota_gate=gate,
    )


class TestDispatcherQuotaAwareClaim:
    def test_claim_skips_exhausted_user(self, qenv, monkeypatch):
        from scraper import dispatch

        uid_ok = _user(qenv, uid="u-ok", quota=100)
        uid_out = _user(qenv, uid="u-out", quota=0)
        conn = db.get_db()
        now = datetime.now(timezone.utc).isoformat()
        # exhausted user's job is OLDER — must be skipped for the ok user's
        conn.execute(
            "INSERT INTO jobs (job_id, user_id, job_type, status, query, regions, total_tasks, created_at, updated_at)"
            " VALUES ('j-old', ?, 'scraper', 'queued', 'q1', '{}', 10, ?, ?)", (uid_out, now, now))
        conn.execute(
            "INSERT INTO jobs (job_id, user_id, job_type, status, query, regions, total_tasks, created_at, updated_at)"
            " VALUES ('j-new', ?, 'scraper', 'queued', 'q2', '{}', 10, ?, ?)", (uid_ok, now, now))
        conn.commit()
        monkeypatch.setattr(dispatch, "MAX_CONCURRENT_SCRAPER_JOBS", 6)
        claimed = dispatch.claim_next_queued_scraper_job()
        assert claimed == "j-new"
        # exhausted user's job stays queued
        st = conn.execute("SELECT status FROM jobs WHERE job_id='j-old'").fetchone()
        assert st["status"] == "queued"

    def test_all_exhausted_yields_none(self, qenv, monkeypatch):
        from scraper import dispatch

        uid_out = _user(qenv, uid="u-x", quota=0)
        conn = db.get_db()
        now = datetime.now(timezone.utc).isoformat()
        conn.execute(
            "INSERT INTO jobs (job_id, user_id, job_type, status, query, regions, total_tasks, created_at, updated_at)"
            " VALUES ('j-x1', ?, 'scraper', 'queued', 'q', '{}', 10, ?, ?)", (uid_out, now, now))
        conn.commit()
        monkeypatch.setattr(dispatch, "MAX_CONCURRENT_SCRAPER_JOBS", 6)
        assert dispatch.claim_next_queued_scraper_job() is None


class TestAdminAndAvailable:
    def test_admin_available_sentinel(self, qenv):
        assert db.get_user_available_quota("anyone", is_admin=True) > 10**9

    def test_available_math(self, qenv):
        uid = _user(qenv, quota=100)
        db.claim_quota_capacity(uid, "ja", 30)
        assert db.get_user_available_quota(uid, is_admin=False) == 70


class TestConcurrentAcquireRace:
    def test_concurrent_acquires_do_not_false_exhaust(self, qenv):
        """Regression (2026-12-04 drill): 8 tasks charging concurrently against
        a 15-unit allowance must dispatch exactly 15 and never mark exhausted
        while balance remains — the pre-lock gate raced sibling claims into
        granted=0 → false exhaustion → premature pause at 5/15."""
        from scraper.quota_gate import QuotaGate

        uid = _user(qenv, quota=15)
        gate = QuotaGate(uid, "jrace", window=25)

        async def scenario():
            results = []
            acquired = 0

            async def one_task():
                nonlocal acquired
                ok = await gate.acquire(1)
                results.append(ok)
                if ok:
                    acquired += 1

            await asyncio.gather(*[one_task() for _ in range(20)])
            return acquired

        acquired = asyncio.run(scenario())
        assert acquired == 15            # exactly the allowance
        assert gate.exhausted            # and NOW genuinely exhausted
        assert gate.claimed_total == 15  # no duplicate claims from the race
        assert db.get_daily_request_count(uid) == 15
