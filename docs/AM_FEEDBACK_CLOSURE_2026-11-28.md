# Account-Manager Feedback — Closure Report

**Date:** 28 November 2026 · **Deployed release:** `ea7c030` · **Rollback tag:** `pre-amfeedback-2026-11-27`

## Issue register (final status table)

| Issue | Root cause confirmed | Implemented | Tested | Deployed | Remaining limitation |
|---|---|---|---|---|---|
| **A1. All Sources ran Blitz-only** (Akshat/Adnan/Gaius/Kennial) | ✅ **Bug**: the plain-filter submit path never sent `budget_mode` (only the lookalike path did) → every filter-mode All-Sources run executed sequential-fill; Blitz consumed the whole budget (prod jobs `16cabb2c`/`f09bcb48`: 10,000 rows, 100% blitz). Compounded by a **hardcoded card label** `'Blitz company search (TAM by People)'` that displayed regardless of sources | ✅ Both submit paths send `budget_mode`; new `tam_sources`+`tam_budget_mode` job columns persist what ran; cards/details show real sources; `0 pages` → source count | ✅ unit + live canary `0ce409a0`: 30 rows = **10 blitz + 10 QE + 10 LO**, adaptive mode persisted | ✅ | GetLeads contributed 0 in canaries (thin niche coverage under keyword-less IT/size/geo filters — surfaced, not hidden) |
| **A2. 10,000-company stop** (Akshat) | ✅ **Intentional at 3 layers** (UI input max, JS clamp, API `le=10_000`) — not provider exhaustion | ✅ All three raised to **100,000**; per-provider retrieval caps unchanged (they bound each leg; `filter_notes` report truncation honestly) | ✅ API accepts 25k (live `da671931`, cancelled cleanly at 8,850 with partial preserved) | ✅ | A single run is still bounded by per-leg caps (QE 2k rows, LO 1k rows, GL 500 credits, blitz page cap) — larger runs return partial + truncation notes, never labeled exhaustive |
| **A3. `Pages: 0` on done jobs** | ✅ **Reporting bug**: UI displayed the `processed` counter (which the D-fix correctly holds at 0 for TAM non-row events) as "pages" | ✅ Meta line now shows the source count from the persisted `tam_sources` | ✅ UI pin tests | ✅ | — |
| **B1. Verification discards uploaded columns** (Gaius) | ✅ **Bug**: the upload path extracted email values only; the output CSV was verification-columns-only | ✅ `<id>_full.csv`: every original row in original order (duplicates included; unparseable emails kept as invalid/unknown), original columns first, verification appended; verification work dedupes by norm and joins back by stable mapping; conflicting names suffixed `_orig`; legacy CSV unchanged; `GET /jobs/{id}/download?variant=full` | ✅ fixture test (names/company/personalization/dup/bad-email) + live E2E `3f508792` (see below) | ✅ | Paste-based (non-upload) verification keeps the legacy schema by design |
| **B2. WizLeads verification** (Gaius/Adnan) | ✅ **Feature**: WizLeads exposes a real `GET /email/verify-email` (status/provider/catchall) — separate plan surface from the finder | ✅ Client method + conservative secondary policy in `verify_flow`: catch_all rows get ONE WizLeads check; **promotion requires mb + valid + catchall=NO**; never demotes; evidence counters in summary | ✅ promotion-matrix unit tests (both directions + disabled-by-default) | ✅ (env `ENABLE_WIZLEADS_VERIFY`, **default OFF**) | Bounded live benchmark required before enabling in production (credits + agreement rates unmeasured) — deliberately not enabled blind |
| **C1. My Jobs filter** (Adnan) | ✅ **Feature request**; team-shared visibility was the intentional rollout default | ✅ `mine=true` SQL-level filter from session identity; Jobs-page All-Team/My toggle remembered in localStorage; team view remains default | ✅ live: `mine=true` → 347 jobs all owned by the caller | ✅ | Legacy shared-account jobs attribute to that account (creator filter shows them under its owner) |
| **D1. Travel industry category missing** (Gaius) + Discolike granularity (Akshat) | ✅ **Gap**: hardcoded 43-industry list had no travel category | ✅ +40 categories incl. **Leisure, Travel and Tourism**, Hotels and Motels, Luxury Goods and Jewelry, Events Services… — **every value live-probe-validated 200** against Blitz's strict enum; 422-probed invalid values (`Travel Agencies`, `Airlines`, `Zoos and Aquaria`) removed | ✅ enum-probe evidence + UI pin | ✅ | Deeper Discolike-style sub-categories require a provider taxonomy that supports them; `Leisure, Travel and Tourism` + description keywords is the correct travel ICP entry today |

## Live production evidence (this deploy)

- **All-Sources canary `0ce409a0`** (IT and Services, 51-200, US, 40 requested, adaptive): **done, 30 companies = 10 blitz + 10 quickenrich + 10 leadocean**; `tam_sources`/`tam_budget_mode` persisted on the job row. The pre-fix equivalent (`16cabb2c`) was 10,000/10,000 blitz.
- **25k budget `da671931`**: accepted, ran to 8,850, **cancelled cleanly with the partial preserved** — large-run stop/resume safety intact.
- **Verify full CSV `3f508792`** (upload with names/company/personalization + duplicate + invalid): output on disk = `first_name,last_name,email,company,personalization,email_norm,classification,verifier,code,message,verified_at,cache_hit`; the duplicate row carries the same cached catch-all verdict as its original; `qa-probe-…@example.invalid` → invalid (fresh check); `postmaster@google.com` → catch_all (30-day cache hit — no re-charge).
- **`mine=true`**: 347 jobs, all attributable to the calling admin.
- Health OK, release uniform `ea7c030`, 0 running jobs at restart, disk 88%.

## Files changed (commit `ea7c030`)

`tam_routes.py` (budget_mode threading, tam_sources persist, 100k le), `routes.py` (mine param, variant=full download, +40 industries), `verify_routes.py` (upload_id/email_col model, full-CSV writer, loader), `verify_flow.py` (WizLeads secondary policy), `wizleads_client.py` (verify_email), `job_store.py` + `job_store_base.py` (tam fields), `db.py` (guarded ALTERs), `frontend/index.html` (budget_mode on filter submit, 100k caps, real source labels, My Jobs toggle + export, full-CSV download), `tests/test_am_feedback_20261127.py` (7 new) + updated pins.

## Rollback

`git revert ea7c030` → restart → tag `pre-amfeedback-2026-11-27`. Schema changes are additive guarded ALTERs (`tam_sources`, `tam_budget_mode`); no data migration needed either direction.

## Remaining recommendations

1. **WizLeads benchmark** (blocking its enable): bounded sample of verified/catch-all/invalid/unknown emails → agreement, incremental recoveries, credits, cost-per-recovered-valid. Then flip `ENABLE_WIZLEADS_VERIFY=true`.
2. **Per-leg cap raise for big runs**: if 100k budgets become routine, raise `TAM_QUICKENRICH_MAX_ROWS`/`TAM_LEADOCEAN_MAX_ROWS` env defaults — they, not the budget, are today's practical ceiling.
3. GL round-2 redistribution (credit-capped, rarely the marginal provider — deferred).
4. Canonical industry taxonomy with provider mappings (aliases/parents) as a follow-up data project rather than more hardcoded strings.
