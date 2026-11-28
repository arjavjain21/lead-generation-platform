"""Structural assertions for the TAM ("Find Companies") page.

Follows the repo's served-HTML assertion convention (see
test_latam_dropdown_options.py / test_preprocessing_checkboxes_present.py):
the shipped index.html is the product, so the page's contract — explainer
copy, filter element ids, the /flows/tam call, and the REMOVAL of the old
sync company-search flow — is pinned here to catch regressions from future
hand edits of the single-file frontend.
"""
from pathlib import Path

import pytest

INDEX = Path(__file__).parent.parent / "index.html"


@pytest.fixture(scope="module")
def html():
    return INDEX.read_text(encoding="utf-8")


# --- Page + navigation -----------------------------------------------------

def test_tam_page_present_with_explainer(html):
    assert 'id="page-search"' in html
    assert "Find Companies (TAM)" in html


def test_nav_label_points_at_tam(html):
    assert 'data-page="search"' in html  # nav key unchanged (same page slot)
    assert ">Find Companies (TAM)</a>" in html


def test_explainer_answers_why_and_where(html):
    # The page must be understandable standalone: what it does, an example,
    # where results go, the contacts-DB save guarantee, and the cost note.
    assert "What this page does" in html
    assert "Head of Marketing" in html
    assert "Jobs</strong> page" in html
    assert "saved to your contacts database automatically" in html
    assert "uses 1 search record" in html


# --- Filters (company side unchanged, people side new) ---------------------

def test_company_filter_ids_survived_for_options_loader(html):
    # loadSearchOptions() fills these by id — renaming them breaks it.
    # (2026-10-07: searchCompanyType single-select became the
    # tamCompanyTypes multi-select checkbox row. 2026-11-25: searchIndustry
    # single-select became the tamIndustrySearch/tamIndustryChips multi-select
    # — the loader now fills only the two remaining <select>s by id.)
    for element_id in (
        # 2026-11-26 (TAM V2): searchEmployeeRange/searchCountry single
        # selects became tamEmployeeSearch/tamCountrySearch chip multi-selects.
        "searchName",
        "tamCompanyTypes",
        "tamIndustrySearch",
        "tamEmployeeSearch",
        "tamCountrySearch",
        "tamKwInclude",
        "tamKwExclude",
    ):
        assert f'id="{element_id}"' in html


def test_people_filter_elements_present(html):
    for element_id in ("tamTitleInclude", "tamTitleExclude", "tamJobLevels",
                       "tamMinPerCompany", "tamMaxCompanies"):
        assert f'id="{element_id}"' in html
    # Seniority checkboxes use the Blitz job_level taxonomy.
    for level in ("C-Team", "VP", "Director", "Manager", "Staff"):
        assert f'value="{level}"' in html


def test_chain_enrich_opt_in_present(html):
    assert 'id="tamChainEnrich"' in html
    assert 'id="tamChainOptions"' in html
    assert 'id="tamMaxDms"' in html
    assert 'id="tamChainTitles"' in html


# --- Job flow contract ------------------------------------------------------

def test_tam_handler_posts_to_flows_tam(html):
    assert "/api/enrichment/flows/tam" in html
    assert "tamFindCompanies" in html


def test_tam_monitors_on_jobs_page_convention(html):
    # Same convention as the domain-enrich flow: navigate to the Jobs page.
    assert "navigateToPage('jobs')" in html


def test_tam_requires_at_least_one_filter_client_side(html):
    assert "Choose at least one filter" in html


# --- Old sync search removed -----------------------------------------------

def test_jobs_card_renders_tam_vocabulary(html):
    # Jobs page must not describe a company search in email/rows terms.
    assert "tam_flow: { t: '🎯 Find Companies (TAM)'" in html
    assert "tam_chain: { t: '🎯→📧 TAM → Contacts'" in html
    assert "const _isTamFlow = job.source_type === 'tam_flow';" in html
    # TAM jobs are exempt from the 0-emails bug warning; they get a
    # "no companies matched" hint instead.
    assert "_isTamFlow && job.status === 'done'" in html
    assert "No companies matched" in html
    # Providers block swaps to a single Source line for TAM jobs.
    assert "TAM discovery" in html  # 2026-11-27: label shows REAL sources now
    # Job titles may come from display_name (what was submitted) — it must
    # stay FIRST in the fallback chain (2026-09-28 naming feature).
    assert "job.display_name || ctx.title || job.display_filename" in html


def test_tam_page_lists_own_runs(html):
    assert 'id="tamRunsCard"' in html
    assert 'id="tamRunsBody"' in html
    assert "function loadTamRuns" in html
    assert "if (pageId === 'search') loadTamRuns();" in html


def test_old_sync_company_search_buttons_gone(html):
    assert "searchAndEnrich" not in html
    assert "searchCompanies" not in html
    assert "displaySearchResults" not in html


def test_old_search_enrich_endpoint_no_longer_called_from_ui(html):
    assert "/api/enrichment/search/companies/enrich" not in html


def test_find_people_and_domain_flows_untouched(html):
    # Neighbouring flows must not have been clipped by the page surgery.
    assert "/api/enrichment/flows/domain-enrich" in html
    assert "downloadLinkedinResults" in html
    assert "downloadDomainResults" in html


def test_lookalike_mode_present(html):
    assert 'id="tamModeExamples"' in html
    assert 'id="tamModeFilters"' in html
    assert 'id="tamExamplesCard"' in html
    assert 'id="tamSeeds"' in html
    assert 'id="tamAnalyzeSeeds"' in html
    assert 'id="tamFindLookalikes"' in html
    assert 'id="tamSeedPanel"' in html
    # Analyze-only mode never creates a job from the UI without the user
    # seeing the profile first.
    assert 'analyze_seeds: true' in html


def test_sources_selector_present(html):
    assert 'id="tamSources"' in html
    assert 'value="both"' in html


def test_chip_panel_renders_shared_traits(html):
    assert "What your examples have in common" in html
    assert "_tamRenderSeedPanel" in html
    # Conflicting-seeds warning copy exists.
    assert "quite different from each other" in html


def test_ranked_note_present(html):
    # Lookalike 2.0: the examples card explains the ranked export.
    assert 'id="tamRankedNote"' in html
    assert "Results are ranked by similarity to your examples (match_score 0-100)" in html
    # The page explainer mentions ranked results too.
    assert "ranked by similarity" in html


class TestCompanyTypeMultiSelect:
    """2026-10-07: company type on the TAM page is a multi-select checkbox
    row (Rashi: Privately Held + Self-Employed together). Blitz-source-only —
    the helper text says so and the GetLeads leg is skipped on typed runs."""

    def test_checkbox_container_replaces_single_select(self, html):
        assert 'id="tamCompanyTypes"' in html
        assert 'id="searchCompanyType"' not in html  # old single-select gone

    def test_loader_builds_checkboxes_from_options(self, html):
        assert "data.company_types" in html
        assert 'cb.name = \'tamCompanyType\'' in html

    def test_submit_collects_checked_types_as_list(self, html):
        assert 'input[name="tamCompanyType"]:checked' in html
        assert "company.type_include = companyTypes" in html
