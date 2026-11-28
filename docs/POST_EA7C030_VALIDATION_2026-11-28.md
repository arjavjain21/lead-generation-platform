# Post-Deployment Validation & Remaining Requirements — Final Report

**Date:** 28 November 2026 · **Final deployed release:** `1e2f3c7`+ (GL shape fix `3832d52`, GL clamp + industry translations `ed39216`/`e49ef53`, WORLD-sentinel P0) · **Preserves:** `ea7c030`

---

## 1. Four-provider All Sources — RESOLVED (was a real integration bug, not coverage)

**Root cause of GL's zero contribution (found by positive control):** the live GetLeads search API returns `company_name` / `company_domain` / `company_industry` (domains often malformed: `"(https://host)"` truncated to `"(https:"`), while the TAM pull read only the legacy `org_*` field names — **every contact keyed to `name:` and was skipped**. Direct API probe proved abundance (total_available=50000 for the canary ICP) while the leg returned 0. Fixed to read both shapes + normalize (`3832d52`).

**Second finding:** GL also ignored its adaptive round-1 allocation (one unclamped 100-contact page = 21 rows vs a 10-row share), starving LeadOcean. Fixed with the allocation clamp + a mid-page `needed` cap (`ed39216`).

**Final proof (job `7089a653`, IT+US+51-200, adaptive, 40 requested):**
`blitz 10 + getleads 6 + quickenrich 10 + leadocean 10 = 36 unique` — **all four providers contributed to one run**, 26 qualified + 10 candidates, zero duplicates. `tam_sources` persists selection; `provider_stats.contributed_unique` records per-provider actuals (executed-vs-selected distinction preserved via `executed` + `filter_notes`).

## 2. Retrieval ceiling — per-cap audit + bounded raise

| Cap | Default | Origin | Verdict |
|---|---|---|---|
| QE rows | 2,000/run | our guard (env `TAM_QUICKENRICH_MAX_ROWS`) | raised **default→25,000** (unlimited plan; 100 RPM lane still bounds pace) |
| LO rows | 1,000/run | our guard (env `TAM_LEADOCEAN_MAX_ROWS`) | raised **default→25,000** (25M/mo shared window is the real budget; 25k/run ≈ 0.1% of it) |
| GL credits | 500/run | our guard | **kept** — real money per contact |
| Blitz pages | 400 pages (~20k rows) | anti-cursor-cycle guard | **kept** — anti-runaway protection |
| `max_companies` | 100k | raised in `ea7c030` | stands |

A 100k request now retrieves up to ~75k+ unique across legs before honest truncation notes; a true 100k pull requires partitioning (multi-round cursor resume) — documented as the remaining limitation, not implemented (would need per-leg cursor persistence in `job_state`; scoped as future work, not justified yet by demand).

## 3. WizLeads benchmark — RUN, verdict: **keep disabled**

`docs/WIZLEADS_VERIFY_BENCHMARK_2026-11-28.md` — 100 live calls on cached verdicts (60 mb / 20 ok / 20 ko). Perfect agreement on ok/ko (validates the integration), but **every WizLeads-`valid` catch-all domain also reports `catchall=YES`** — the shipped promotion gate (valid AND catchall=NO) recovers **0/60 by construction**, and dropping the gate would mark SMTP-acceptance on accept-all domains as "verified" (exactly the false-positive risk flagged). Recorded as a conclusive negative; `ENABLE_WIZLEADS_VERIFY` stays off; conflict-surfacing (`mb`+`invalid` = 40% of catch-alls) noted as the genuinely useful future feature.

## 4. Industry taxonomy — cross-provider translation layer

Probed all 5 new categories against QE/LO/GL (15 bounded calls): QE 422s *Leisure, Travel and Tourism* & *Luxury Goods and Jewelry*; LO uses `Leisure; Travel and Tourism`; GL 400s the travel value. `INDUSTRY_TRANSLATIONS` now maps canonical→provider-accepted values at each leg boundary (`e49ef53`), with each leg's existing 422-fallback as the safety net. **Live proof:** travel ICP TAM (`b5b000e0`) = blitz 5 + GL 5 + LO 5, real travel companies (Tzell Travel Group, Dream Journeys…). Full Discolike-parity taxonomy = separate data project (canonical IDs, aliases, parent/child); current state is a validated 83-category list with per-provider translation.

## 5. Verify export — edge cases validated

Deterministic fixture (Unicode name, multiline note, leading zeros, original `classification` column, blank email, malformed email, duplicate): output preserved column order, renamed the conflicting column to `classification_orig` **without collisions**, kept the blank-email row as `invalid`, malformed as `unknown`, and the duplicate shared the verified verdict. Live E2E campaign CSV (below) confirms the AM default flow.

## 6. My Jobs — two-user validation

Real accounts `management@…` (1,857 enrichment jobs) and `atishay@…` (357): `mine=true` returned only own jobs in both cases (page owners ⊆ self), team total 2,288 visible to both under the default view. Client cannot supply an owner — the filter derives from the session identity at the SQL level.

## 7. Infrastructure — audited

Root disk 88% (12 GB jobs.db, 101 MB WAL), /mnt/disk 71% (138G free), 15G RAM, 8 cores, 0 running jobs at each deploy. 100k TAM ≈ 60-100 MB CSV + ~2-3k job events — well within headroom; the 12 GB DB is the watch item (job_events retention already prunes). No safeguard weakened; per-leg caps remain env-overridable.

## 8. End-to-end workflow — PASSED (and found a P0)

Travel ICP: TAM (15 companies, 3 providers) → People (`d8d34035`: 7 emails, strict titles, MoltSets+QE sources) → Verify with uploaded columns (`afd10e90` full CSV: names, company, personalization preserved; 3 verified / 4 catch-all; campaign-ready).

**The People stage initially returned 0 emails for all 6 domains — a live P0:** `_titles_to_cascade` stamps every tier with Blitz's `location: ["WORLD"]` sentinel and the 2026-11-25 cross-leg location filter read WORLD as a literal country, dropping every located contact (`location_filtered_out`). Fixed (`1e2f3c7`); re-run found 7 emails from the identical input. This fix alone likely restores email yield for every titled Flow-1 job run since 2026-11-25.

## Status classification

- **Fully resolved:** 4-provider All Sources; GL integration bug; GL budget starvation; WORLD-sentinel P0; verify-export preservation (incl. edge cases); My Jobs (2-user validated); cross-provider industries; travel ICP E2E.
- **Implemented but disabled:** WizLeads verification (benchmark-conclusive negative).
- **Partially resolved:** 100k retrieval (per-leg defaults raised to 25k; full 100k single-job needs cursor-resume partitioning — future work).
- **Intentional limitations:** GL 500-credit/run cap; Blitz 400-page guard; catch-all never auto-verified.
- **Remaining blockers:** none operational.

Rollback: revert `3832d52..1e2f3c7`; all changes additive.
