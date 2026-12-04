"""Quota panel UI (2026-12-04) — pins the PR-1 visibility surface.

Asserts the scraper form ships:
- the always-on quota panel (line / per-job breakdown containers)
- renderScraperQuotaPanel wiring + refresh on job start AND on rejection
- scope-hint quota copy: needed vs remaining, multi-day note, reset label
- overnight-carryover flag rendered in the per-job breakdown
"""

import re
from pathlib import Path

import pytest

INDEX_HTML = Path(__file__).parent.parent / "index.html"


@pytest.fixture(scope="module")
def html_content():
    return INDEX_HTML.read_text()


class TestQuotaPanelPresent:
    def test_panel_containers_exist(self, html_content):
        assert 'id="scraperQuotaPanel"' in html_content
        assert 'id="scraperQuotaLine"' in html_content
        assert 'id="scraperQuotaDetails"' in html_content
        assert 'id="scraperQuotaJobs"' in html_content

    def test_panel_css_shipped(self, html_content):
        assert ".scraper-quota-panel" in html_content
        assert ".quota-job .carry" in html_content

    def test_renderer_defined_and_called(self, html_content):
        assert "function renderScraperQuotaPanel(" in html_content
        # the scope-hint fetch populates the panel
        assert "renderScraperQuotaPanel(data.quota)" in html_content


class TestScopeHintQuotaCopy:
    def test_hint_uses_quota_fields(self, html_content):
        assert "quota.remaining" in html_content
        assert "data.multi_day_supported" in html_content
        assert "quota.days" in html_content or "quota days" in html_content

    def test_hint_shows_reset_timezone(self, html_content):
        assert "quota.timezone" in html_content

    def test_hint_refresh_after_start(self, html_content):
        # both the success AND the rejection path refresh the panel
        starts = html_content.count("scraperScopeCacheKey = null;\n                    updateScraperScopeHint();")
        assert starts >= 2


class TestPerJobBreakdown:
    def test_carryover_flag_rendered(self, html_content):
        assert "started_previous_day" in html_content
        assert "usage carries into today" in html_content

    def test_uncertain_category_rendered(self, html_content):
        assert "unreconciled" in html_content

    def test_failed_tasks_rendered(self, html_content):
        assert "tasks_failed" in html_content


class TestQuotaPausedBadge:
    def test_status_label_distinguishes_quota_pause(self, html_content):
        assert "quota_paused" in html_content
        assert "Paused — daily quota" in html_content

    def test_status_label_receives_job_context(self, html_content):
        assert "jobStatusLabel(job.status, job)" in html_content
