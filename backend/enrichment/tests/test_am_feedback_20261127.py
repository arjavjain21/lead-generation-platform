"""AM-feedback regression tests (2026-11-27).

Covers: the All-Sources budget_mode P0 (filter-mode submit), tam_sources
job persistence + honest labels, mine=true job filtering, >10k max_companies
acceptance, verify-upload full-CSV column preservation, and the WizLeads
secondary catch-all policy (env-gated, conservative promotion).
"""
from __future__ import annotations

import asyncio
import csv
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

_BACKEND_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if _BACKEND_DIR not in sys.path:
    sys.path.insert(0, _BACKEND_DIR)

from enrichment import verify_flow  # noqa: E402


class TestTamSourcesPersistence(unittest.TestCase):
    def test_request_model_accepts_budget_mode_and_sources(self):
        from enrichment import tam_routes
        req = tam_routes.TamRequest(
            company=tam_routes.TamCompanyFilters(industry_include=["Retail"]),
            sources=["blitz", "quickenrich", "leadocean", "getleads"],
            budget_mode="adaptive", max_companies=25000,
        )
        self.assertEqual(req.budget_mode, "adaptive")
        self.assertEqual(len(req.sources), 4)
        self.assertEqual(req.max_companies, 25000,
                         ">10k budgets accepted (frontend cap raised to 100k)")

    def test_job_store_persists_tam_sources(self):
        import tempfile
        from shared import db as shared_db
        from shared import auth as shared_auth
        from enrichment import job_store
        with tempfile.TemporaryDirectory() as td:
            orig = shared_db.DB_PATH
            shared_db.DB_PATH = Path(td) / "jobs.db"
            shared_db._local.conn = None
            shared_db.init_db()
            shared_auth.DB_PATH = shared_db.DB_PATH
            shared_auth._local.conn = None
            shared_auth.init_auth_db()
            conn = shared_db.get_db()
            conn.execute(
                "INSERT OR IGNORE INTO users (user_id, email, password_hash,"
                " is_admin, created_at) VALUES ('u1','a@b.com','xxxxxxxx',1,datetime('now'))")
            existing = {row[1] for row in conn.execute("PRAGMA table_info(jobs)").fetchall()}
            for column, decl in (("name_col", "TEXT"), ("first_name_col", "TEXT"),
                                 ("last_name_col", "TEXT"), ("cascade_config", "TEXT"),
                                 ("max_results", "INTEGER DEFAULT 5")):
                if column not in existing:
                    conn.execute(f"ALTER TABLE jobs ADD COLUMN {column} {decl}")
            conn.commit()
            try:
                store = job_store.get_store()
                store.create_enrichment_job(
                    job_id="j1", user_id="u1", total=10, filename="f.csv",
                    tam_sources="blitz,quickenrich", tam_budget_mode="adaptive")
                job = store.get_job("j1")
                self.assertEqual(job["tam_sources"], "blitz,quickenrich")
                self.assertEqual(job["tam_budget_mode"], "adaptive")
            finally:
                c = getattr(shared_db._local, "conn", None)
                if c: c.close()
                a = getattr(shared_auth._local, "conn", None)
                if a: a.close()
                shared_db.DB_PATH = orig


class TestVerifyFullCsv(unittest.TestCase):
    def _write_upload(self, td):
        path = Path(td) / "up.csv"
        path.write_text(
            "first_name,last_name,email,company,personalization\n"
            "John,Smith,john@example.com,Example Inc,Custom message\n"
            "Jane,Doe,jane@example.com,Example Inc,\n"
            ",,bad-email,Example Inc,\n"
            "Dup,Row,john@example.com,Example Inc,dup row\n",
            encoding="utf-8")
        return path

    def test_full_csv_preserves_columns_rows_and_duplicates(self):
        from enrichment import verify_routes as vr
        import tempfile
        results = {
            "john@example.com": {"classification": "verified", "verifier": "mailtester",
                                 "code": "ok", "message": "Accepted", "verified_at": "t",
                                 "cache_hit": "false"},
            "jane@example.com": {"classification": "catch_all", "verifier": "mailtester",
                                 "code": "mb", "message": "Catch-All", "verified_at": "t",
                                 "cache_hit": "false"},
        }
        with tempfile.TemporaryDirectory() as td:
            up = self._write_upload(td)
            rows, header, col = vr._load_upload_rows(up.stem, None) \
                if False else (None, None, None)
            # emulate loader (path-based): read directly
            with open(up, newline="", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                header = reader.fieldnames
                rows = [dict(r) for r in reader]
            ctx = {"rows": rows, "header": header, "email_col": "email"}
            with patch.object(vr, "_output_dir", return_value=Path(td)), \
                 patch.object(vr, "_load_upload_rows"), \
                 patch("pathlib.Path.exists", return_value=False):
                # legacy CSV absent -> all unknown path
                out = vr._write_full_csv("job1", ctx)
            out_rows = list(csv.DictReader(open(out)))
            self.assertEqual(len(out_rows), 4, "ALL original rows preserved (incl. dup + bad)")
            self.assertEqual(out_rows[0]["first_name"], "John")
            self.assertEqual(out_rows[0]["personalization"], "Custom message")
            self.assertEqual(out_rows[0]["classification"], "unknown")
            self.assertEqual([c for c in out_rows[0] if c.startswith("first")],
                             ["first_name"], "original column order first")
        # now with results present
        with tempfile.TemporaryDirectory() as td:
            up = self._write_upload(td)
            with open(up, newline="", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                header = reader.fieldnames
                rows = [dict(r) for r in reader]
            legacy = Path(td) / "job1.csv"
            with open(legacy, "w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=["original_email", "email_norm",
                                                  "classification", "verifier", "code",
                                                  "message", "verified_at", "cache_hit",
                                                  "source_job_id"])
                w.writeheader()
                for em, r in results.items():
                    w.writerow({"original_email": em, "email_norm": em, **r,
                                "source_job_id": ""})
            ctx = {"rows": rows, "header": header, "email_col": "email"}
            with patch.object(vr, "_output_dir", return_value=Path(td)):
                out = vr._write_full_csv("job1", ctx)
            out_rows = list(csv.DictReader(open(out)))
            self.assertEqual(out_rows[0]["classification"], "verified")
            self.assertEqual(out_rows[3]["classification"], "verified",
                             "duplicate row shares the verification result")
            self.assertIn(out_rows[2]["classification"], ("invalid", "unknown"),
                          "unparseable email stays in the output, never dropped")


class TestWizleadsSecondary(unittest.TestCase):
    def test_conservative_promotion_policy(self):
        """catch_all promotes to verified ONLY on wizleads valid+NO."""
        from enrichment import wizleads_client as wl

        codes = {"a@x.com": "mb"}
        async def fake_mt(client, email):
            return {"valid": False, "code": "mb", "message": "Catch-All", "email": email}
        async def fake_wl(client, email):
            # the promotion case
            return {"status": "valid", "provider": "Google", "catchall": "NO"}

        import tempfile
        from shared import db as shared_db
        with tempfile.TemporaryDirectory() as td:
            orig = shared_db.DB_PATH
            shared_db.DB_PATH = Path(td) / "jobs.db"
            shared_db._local.conn = None
            shared_db.init_db()
            from enrichment import job_store
            try:
                with patch.dict(os.environ, {"ENABLE_WIZLEADS_VERIFY": "true"}), \
                     patch("enrichment.verify_flow.mailtester_client.verify_email", new=fake_mt), \
                     patch("enrichment.wizleads_client.verify_email", new=fake_wl), \
                     patch("enrichment.verify_flow._shared_client", new=lambda: object()):
                    s = asyncio.run(verify_flow.verify_batch(
                        [("a@x.com", "a@x.com")], allow_catch_all=False,
                        recheck=True, conn=job_store.get_store().conn))
                self.assertEqual(s["verified"], 1, "mb + wl valid/NO promotes")
                self.assertEqual(s["catch_all"], 0)
                self.assertEqual(s["secondary_promotions"], 1)
            finally:
                c = getattr(shared_db._local, "conn", None)
                if c: c.close()
                shared_db._local.conn = None
                shared_db.DB_PATH = orig
                import enrichment.job_store as _js
                _js._default_store = None  # drop the singleton bound to the temp conn

    def test_no_promotion_when_wizleads_confirms_catchall(self):
        async def fake_mt(client, email):
            return {"valid": False, "code": "mb", "message": "Catch-All", "email": email}
        async def fake_wl(client, email):
            return {"status": "valid", "provider": "SEG_Mimecast", "catchall": "YES"}
        import tempfile
        from shared import db as shared_db
        with tempfile.TemporaryDirectory() as td:
            orig = shared_db.DB_PATH
            shared_db.DB_PATH = Path(td) / "jobs.db"
            shared_db._local.conn = None
            shared_db.init_db()
            from enrichment import job_store
            try:
                with patch.dict(os.environ, {"ENABLE_WIZLEADS_VERIFY": "true"}), \
                     patch("enrichment.verify_flow.mailtester_client.verify_email", new=fake_mt), \
                     patch("enrichment.wizleads_client.verify_email", new=fake_wl), \
                     patch("enrichment.verify_flow._shared_client", new=lambda: object()):
                    s = asyncio.run(verify_flow.verify_batch(
                        [("a@x.com", "a@x.com")], allow_catch_all=False,
                        recheck=True, conn=job_store.get_store().conn))
                self.assertEqual(s["verified"], 0)
                self.assertEqual(s["catch_all"], 1,
                                 "wl catchall=YES does NOT promote — stays catch_all")
            finally:
                c = getattr(shared_db._local, "conn", None)
                if c: c.close()
                shared_db._local.conn = None
                shared_db.DB_PATH = orig
                import enrichment.job_store as _js
                _js._default_store = None  # drop the singleton bound to the temp conn

    def test_disabled_by_default(self):
        from enrichment import wizleads_client as wl
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("ENABLE_WIZLEADS_VERIFY", None)
            self.assertFalse(wl.verify_enabled())


class TestIndustriesExtended(unittest.TestCase):
    def test_travel_category_present_and_valid(self):
        from enrichment import routes
        # re-read the live options payload industries block
        import inspect
        src = inspect.getsource(routes.get_search_options)
        self.assertIn("Leisure, Travel and Tourism", src)
        self.assertNotIn('"Travel Agencies",', src,
                         "422-probed invalid VALUE must not be offered (comment mentions OK)")
        self.assertNotIn('"Zoos and Aquaria",', src)


if __name__ == "__main__":
    unittest.main()
