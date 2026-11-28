# WizLeads Verification Benchmark — 2026-11-28

**Sample:** 100 cached MailTester verdicts (60 catch-all `mb`, 20 verified `ok`, 20 invalid `ko`), drawn from `verify_results` (real production verification data). One WizLeads `GET /email/verify-email` call per address, ~3 RPS, 45 s timeout.

## Results

| MailTester → | WizLeads verdict | Count | catchall=NO | Agreement |
|---|---|---|---|---|
| `ok` (20) | valid 20 | 20 | 10 | **100%** |
| `ko` (20) | invalid 20 | 15 | **100%** |
| `mb` (60) | valid 36 / invalid 24 | 0 | — (see below) | N/A — resolution attempt |

Latency p50 2.21 s, max 18.06 s. Zero rate-limit or auth failures.

## Key finding: the current promotion policy recovers ZERO emails

Every one of the 60 catch-all domains that WizLeads itself scored `valid` also reports `catchall=YES` — these are genuinely accept-all domains (londongold.com, citybirddetroit.com, thevintagetwin.com — jewelry/retail SEG domains, exactly the niche catch-all population). Our conservative rule (*promote only on valid AND catchall=NO*) can therefore never fire on the very population it targets: **on a catch-all domain, an SMTP-level verifier that reports the domain's catch-all flag will always say YES.** The `catchall=NO` gate is self-defeating for this use.

## What the evidence does and does not support

- **Strong agreement on the easy cases** (ok→valid, ko→invalid: 40/40) validates the integration mechanically — auth, parsing, and semantics work.
- **`mb` → WizLeads `valid` (36/60) is NOT proof the specific mailbox exists.** On a catch-all domain, "valid" from any SMTP-probing verifier means *the SMTP dialogue accepted the recipient* — which an accept-all server does for any address. WizLeads' own catchall=YES on all 36 confirms they know this. Promoting those to "verified" would be exactly the false-positive risk the review warned about (a jewelry-store accept-all domain would mark every guessed address as verified).
- **`mb` → WizLeads `invalid` (24/60)** is interesting but also not mailbox-level proof — accept-all servers sometimes reject on other grounds (full mailbox, RBL, policy).

## Verdict: keep disabled

`ENABLE_WIZLEADS_VERIFY` stays **off**. The benchmark is *conclusive in the negative direction*: the shipped promotion policy recovers 0/60 by construction, and the only way to make it recover emails (drop the catchall=NO gate) would promote SMTP-acceptance on accept-all domains as "verified" — a material false-positive risk with no deliverability evidence to support it.

## What WizLeads verification IS still useful for (recorded, no classification change)

- **Conflict surfacing**: `mb + wizleads invalid` (24/60 = 40% of catch-alls) is a meaningful risk signal. Recommended future work: a `verification_conflict` evidence column (never a demotion — our never-demote policy stands) so operators can deprioritize those rows manually.
- **Corroboration**: on `unknown` MailTester results (validator outage), a WizLeads verdict could break ties — but that population is small and wasn't benchmarked.

Cost note: 100 calls consumed from the WizLeads plan (credits not exposed by the endpoint; monitor plan usage if this is ever enabled).

**Kill switch preserved:** `ENABLE_WIZLEADS_VERIFY` (default `false`); no cache, classification, or export behavior changed while off.
