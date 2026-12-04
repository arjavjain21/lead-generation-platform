"""Quota accounting semantics (2026-12-04 audit — Rashi incident).

Pins the PR-1 layer:
- Quota day rolls at midnight Asia/Kolkata (QUOTA_TZ), not UTC.
- Deploying inside the 00:00–18:30 UTC window keeps the IST date string
  equal to the UTC date string → no duplicate allowance on transition.
- Usage settlement (per task) lands in BOTH ledgers atomically with the
  task checkpoint — no batch-of-10 window, exact under crash.
- Failed tasks are distinguished: attempt billed, completion not counted.
- Admins are exempt (no settlement rows).
- daily_quota=0 is a real override; NULL falls back to the env default.
- The rejection message explains estimate vs remaining + reset time.
- The overview API attributes today's usage per job and flags overnight
  carryover (jobs STARTED on a previous quota-day).

DB isolation follows the established pattern (monkeypatched db.DB_PATH,
thread-local conns reset — see test_admin_user_mgmt).
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone

import pytest

_BACKEND_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _BACKEND_DIR not in sys.path:
    sys.path.insert(0, _BACKEND_DIR)

import shared.auth as auth  # noqa: E402
import shared.db as db  # noqa: E402
from scraper.job_store import ScraperJobStore  # noqa: E402


@pytest.fixture()
def quota_env(tmp_path, monkeypatch):
    shared_db = tmp_path / "quota_shared.db"
    monkeypatch.setattr(db, "DB_PATH", shared_db)
    monkeypatch.setattr(db._local, "conn", None, raising=False)
    monkeypatch.setattr(auth, "DB_PATH", shared_db)
    monkeypatch.setattr(auth._local, "conn", None, raising=False)
    # fresh per-test quota cache (no cross-test leakage of resolved limits)
    monkeypatch.setattr(db, "_quota_cache", {})
    db.init_db()
    auth.init_auth_db()
    # Scraper-store DDL that only exists in the legacy prod DB (fresh installs
    # and tests create it manually — same pattern as test_scraper_dispatch).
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
        """
        CREATE TABLE IF NOT EXISTS task_checkpoints (
            job_id TEXT,
            center_name TEXT,
            center_state TEXT,
            zoom INTEGER,
            result_count INTEGER,
            completed_at TEXT,
            checkpoint_time TEXT,
            PRIMARY KEY (job_id, center_name, center_state, zoom)
        );
        """
    )
    conn.commit()
    return db


def _make_user(quota_env, user_id="u-quota", quota=None, admin=0):
    conn = db.get_db()
    conn.execute(
        "INSERT INTO users (user_id, email, password_hash, is_admin, daily_quota, is_active, created_at)"
        " VALUES (?, ?, 'x', ?, ?, 1, ?)",
        (user_id, f"{user_id}@t.local", admin, quota, datetime.now(timezone.utc).isoformat()),
    )
    conn.commit()
    return user_id


class TestQuotaDayTimezone:
    def test_day_rolls_at_kolkata_midnight(self, quota_env):
        # 18:29 UTC on Dec 4 == 23:59 IST Dec 4; 18:31 UTC == 00:01 IST Dec 5
        assert db.quota_day_for(datetime(2026, 12, 4, 18, 29, tzinfo=timezone.utc)) == "2026-12-04"
        assert db.quota_day_for(datetime(2026, 12, 4, 18, 31, tzinfo=timezone.utc)) == "2026-12-05"

    def test_deploy_window_utc_safe(self, quota_env):
        """Inside 00:00–18:30 UTC the IST date == UTC date → no double allowance."""
        for hour in range(0, 18):
            for minute in (0, 15, 30 - 1 if hour == 17 else 45):
                ts = datetime(2026, 12, 4, hour, minute, tzinfo=timezone.utc)
                assert db.quota_day_for(ts) == ts.strftime("%Y-%m-%d")

    def test_resets_at_is_next_kolkata_midnight(self, quota_env):
        # 10:32 UTC Dec 4 == 16:02 IST Dec 4 → reset at 00:00 IST Dec 5 = 18:30 UTC Dec 4
        resets = db.quota_resets_at(datetime(2026, 12, 4, 10, 32, tzinfo=timezone.utc))
        assert resets == datetime(2026, 12, 4, 18, 30, tzinfo=timezone.utc)
        # just after midnight IST → next reset is the following IST midnight
        resets2 = db.quota_resets_at(datetime(2026, 12, 4, 18, 31, tzinfo=timezone.utc))
        assert resets2 == datetime(2026, 12, 5, 18, 30, tzinfo=timezone.utc)

    def test_unknown_tz_falls_back_to_utc(self, quota_env, monkeypatch):
        monkeypatch.setenv("QUOTA_TZ", "Mars/Olympus")
        import importlib
        importlib.reload(db)
        try:
            assert db.QUOTA_TZ_NAME == "UTC"
        finally:
            monkeypatch.delenv("QUOTA_TZ")
            importlib.reload(db)


class TestAtomicSettlement:
    def _store(self):
        return ScraperJobStore(db.get_db())

    def test_settlement_joins_checkpoint_commit(self, quota_env):
        uid = _make_user(quota_env)
        store = self._store()
        store.create_scraper_job(job_id="j1", user_id=uid, query="q", regions={}, total_tasks=3)
        store.write_task_checkpoint(
            "j1", "Austin", "TX", 10, 5, quota_user_id=uid
        )
        assert db.get_daily_request_count(uid) == 1
        row = db.get_db().execute(
            "SELECT attempts, tasks_completed, tasks_failed FROM daily_api_requests_by_job"
            " WHERE user_id=? AND job_id='j1'", (uid,)
        ).fetchone()
        assert row["attempts"] == 1 and row["tasks_completed"] == 1 and row["tasks_failed"] == 0
        job = store.get_job("j1")
        assert job["checkpoint_count"] == 1

    def test_failed_task_billed_as_attempt_not_completion(self, quota_env):
        uid = _make_user(quota_env)
        store = self._store()
        store.create_scraper_job(job_id="j2", user_id=uid, query="q", regions={}, total_tasks=3)
        store.write_task_checkpoint(
            "j2", "Austin", "TX", 11, 0, quota_user_id=uid, task_failed=True
        )
        row = db.get_db().execute(
            "SELECT attempts, tasks_completed, tasks_failed FROM daily_api_requests_by_job"
            " WHERE user_id=? AND job_id='j2'", (uid,)
        ).fetchone()
        assert row["attempts"] == 1 and row["tasks_completed"] == 0 and row["tasks_failed"] == 1
        assert db.get_daily_request_count(uid) == 1

    def test_admin_exempt_writes_no_ledger_rows(self, quota_env):
        uid = _make_user(quota_env, user_id="u-admin", admin=1)
        store = self._store()
        store.create_scraper_job(job_id="j3", user_id=uid, query="q", regions={}, total_tasks=1)
        store.write_task_checkpoint("j3", "Austin", "TX", 10, 2, quota_user_id=None)
        n = db.get_db().execute("SELECT COUNT(*) c FROM daily_api_requests_by_job").fetchone()["c"]
        assert n == 0

    def test_rollback_leaves_neither_checkpoint_nor_usage(self, quota_env):
        uid = _make_user(quota_env)
        conn = db.get_db()
        store = ScraperJobStore(conn)
        store.create_scraper_job(job_id="j4", user_id=uid, query="q", regions={}, total_tasks=2)
        conn.execute("BEGIN")
        db.settle_quota_usage(conn, uid, "j4", attempts=1, tasks_completed=1)
        conn.execute("ROLLBACK")
        assert db.get_daily_request_count(uid) == 0
        n = db.get_db().execute("SELECT COUNT(*) c FROM daily_api_requests_by_job").fetchone()["c"]
        assert n == 0


class TestQuotaResolution:
    def test_null_quota_uses_env_default(self, quota_env, monkeypatch):
        uid = _make_user(quota_env, quota=None)
        monkeypatch.setattr(db, "DEFAULT_USER_DAILY_QUOTA", 100000)
        assert db.get_user_daily_quota(uid) == 100000

    def test_zero_quota_is_a_real_override(self, quota_env):
        uid = _make_user(quota_env, quota=0)
        assert db.get_user_daily_quota(uid) == 0
        ok, msg = db.check_daily_request_limit(uid, is_admin=False, estimated_requests=1)
        assert not ok and "0 remain today" in msg

    def test_explicit_override_preserved(self, quota_env):
        uid = _make_user(quota_env, quota=500000)
        assert db.get_user_daily_quota(uid) == 500000

    def test_admin_exempt(self, quota_env):
        ok, msg = db.check_daily_request_limit("anyone", is_admin=True, estimated_requests=10**9)
        assert ok and msg == ""


class TestRejectionMessage:
    def test_message_explains_estimate_vs_remaining(self, quota_env):
        uid = _make_user(quota_env, quota=100000)
        db.record_api_requests(uid, 40770)
        ok, msg = db.check_daily_request_limit(uid, is_admin=False, estimated_requests=88638)
        assert not ok
        assert "88,638" in msg          # the estimate
        assert "59,230" in msg          # remaining
        assert "40,770" in msg          # used
        assert "100,000" in msg         # limit
        assert "narrow the region" in msg.lower() or "Narrow the region" in msg

    def test_message_distinguishes_overfull_scope(self, quota_env):
        uid = _make_user(quota_env, quota=100000)
        ok, msg = db.check_daily_request_limit(uid, is_admin=False, estimated_requests=300000)
        assert not ok
        assert "exceeds a full day" in msg

    def test_rashi_scenario_unblocks_after_raise(self, quota_env):
        uid = _make_user(quota_env, quota=None)
        db.record_api_requests(uid, 40770)
        ok, _ = db.check_daily_request_limit(uid, is_admin=False, estimated_requests=88638)
        assert not ok
        conn = db.get_db()
        conn.execute("UPDATE users SET daily_quota=500000 WHERE user_id=?", (uid,))
        conn.commit()
        db.invalidate_quota_cache(uid)
        ok, _ = db.check_daily_request_limit(uid, is_admin=False, estimated_requests=88638)
        assert ok


class TestQuotaOverview:
    def test_overview_attributes_and_flags_carryover(self, quota_env):
        uid = _make_user(quota_env, quota=100000)
        conn = db.get_db()
        # A job STARTED yesterday (IST) that billed into today + one started today
        conn.execute(
            "INSERT INTO jobs (job_id, user_id, job_type, status, query, regions,"
            " total_tasks, done_tasks, created_at, updated_at, is_resumable)"
            " VALUES ('overnight', ?, 'scraper', 'abandoned', 'commercial insurance', '{}',"
            " 88638, 48078, ?, ?, 1)",
            (uid, "2026-12-03T05:51:08+00:00", "2026-12-04T06:29:40+00:00"),
        )
        conn.execute(
            "INSERT INTO jobs (job_id, user_id, job_type, status, query, regions,"
            " total_tasks, done_tasks, created_at, updated_at)"
            " VALUES ('fresh', ?, 'scraper', 'running', 'cannabis dispensary', '{}',"
            " 88638, 1000, '2026-12-04T11:00:56+00:00', '2026-12-04T11:30:00+00:00')",
            (uid,),
        )
        conn.commit()
        db.record_api_requests(uid, 40770)
        conn.execute(
            "INSERT INTO daily_api_requests_by_job (user_id, date, job_id, attempts, tasks_completed)"
            " VALUES (?, ?, 'overnight', 40770, 40770)"
            " ON CONFLICT(user_id, date, job_id) DO UPDATE SET attempts=40770",
            (uid, db._today_date()),
        )
        conn.commit()
        overview = db.get_user_quota_overview(uid, is_admin=False)
        assert overview["used"] == 40770
        assert overview["remaining"] == 59230
        assert overview["limit"] == 100000
        jobs = {j["job_id"]: j for j in overview["jobs"]}
        assert jobs["overnight"]["attempts"] == 40770
        assert jobs["overnight"]["started_previous_day"] is True
        # outstanding = remaining work of queued/running only (abandoned excluded)
        assert overview["outstanding"] == 88638 - 1000
        assert overview["active_jobs"][0]["job_id"] == "fresh"
        assert overview["resets_at"] is not None
        assert overview["timezone"] == db.QUOTA_TZ_NAME

    def test_admin_overview_shape(self, quota_env):
        overview = db.get_user_quota_overview("u-admin", is_admin=True)
        assert overview["is_admin"] is True
        assert overview["jobs"] == [] and overview["outstanding"] == 0
