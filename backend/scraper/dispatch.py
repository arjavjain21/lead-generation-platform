"""
Scraper job dispatcher — platform-wide concurrency cap (2026-08-24 incident).

Root cause of the repeated "abandoned jobs": gunicorn's round-robin can pile
several heavy scraper jobs (each 8 crawler workers × 3 zoom levels) onto ONE
process. Combined with the /enrich flood sharing the same 4 workers, the
worker hits the cgroup memory ceiling, the event loop stalls in swap-thrash,
heartbeats stop, and every job on that worker gets reaped as 'abandoned'.

Fix: jobs are created in status='queued' and a dispatcher claims them one at
a time, respecting TWO caps:
  - MAX_CONCURRENT_SCRAPER_JOBS   — platform-wide, across all 4 workers
  - SCRAPER_JOBS_PER_WORKER       — per process, so one worker can never
                                    hoard every slot (today's failure mode)

The claim is an atomic compare-and-set (UPDATE ... WHERE status='queued') —
SQLite serializes writers, so with 4 workers each running a dispatch loop,
exactly one wins per claim. Queued jobs hold no worker resources (no event,
no runner, no memory) so a deep backlog costs nothing.

Also hosts the runtime guard loop: reaps stale-running scraper jobs every
minute (heartbeat-aware, same rule as the boot reaper) and feeds freshly
abandoned ones to auto-resume. This closes the gap where a frozen worker's
jobs sat 'running' until the NEXT worker boot noticed them (up to ~30 min
under max-requests recycling).

Safety properties:
- A queued job can be cancelled normally (cancel endpoint accepts 'queued').
- The stale-reaper never touches queued jobs (running-only query) — a backlog
  can wait indefinitely without being falsely abandoned.
- If a worker dies between claim and launch, the job's heartbeat never starts,
  the runtime guard reaps it as stale-running, and auto-resume re-queues it.
- Best-effort everywhere: a dispatcher crash must never take down a worker.
"""

from __future__ import annotations

import asyncio
import ctypes
import gc
import logging
import os
from typing import Any, Awaitable, Callable

from shared import db
from shared.env_utils import env_float

logger = logging.getLogger(__name__)

# Platform-wide cap on concurrently RUNNING scraper jobs (all workers
# combined). 14 jobs at once was the freeze recipe; 6 keeps total in-flight
# crawl tasks near ~48 while leaving memory headroom for the /enrich flood
# sharing the same processes.
MAX_CONCURRENT_SCRAPER_JOBS = int(os.getenv("MAX_CONCURRENT_SCRAPER_JOBS", "6"))

# How many oldest queued jobs the quota-aware claim inspects per tick (PR2).
CLAIM_SCAN = int(os.getenv("SCRAPER_CLAIM_SCAN", "25"))

# Lane reservation (2026-12-06, D7 queue-fairness): a job with more tasks
# than this is a "giant" (observed: user sweeps of 88,638 tasks running
# 12-24h). While ANY giant is running, giants are skipped in the claim scan
# so they can hold at most ONE slot — with MAX_CONCURRENT_SCRAPER_JOBS=2
# that guarantees interactive jobs a lane (the 2026-12-04/05 incident: a
# 12.5h sweep starved 40 small jobs for the queue's only slot). Small jobs
# are never skipped, so giants can't be starved either: they get the slot
# back as soon as no giant holds one. Set 0 to disable (pure FIFO).
BIG_JOB_TASKS = int(os.getenv("SCRAPER_BIG_JOB_TASKS", "5000"))

# Per-worker cap. Without this, one worker's poll loop could claim every free
# slot in a burst and recreate the single-process pileup (2026-08-24).
SCRAPER_JOBS_PER_WORKER = int(os.getenv("SCRAPER_JOBS_PER_WORKER", "2"))

# How often each worker's dispatch loop looks for a free slot.
DISPATCH_POLL_SECONDS = env_float("SCRAPER_DISPATCH_POLL_SECONDS", "5")

# How often the runtime guard reaps stale jobs + triggers auto-resume.
GUARD_POLL_SECONDS = env_float("SCRAPER_GUARD_POLL_SECONDS", "60")


def count_running_scraper_jobs() -> int:
    """Number of scraper jobs currently in status='running' (all workers)."""
    conn = db.get_db()
    row = conn.execute(
        "SELECT COUNT(*) AS n FROM jobs WHERE job_type='scraper' AND status='running'"
    ).fetchone()
    return int(row["n"]) if row else 0


def claim_next_queued_scraper_job() -> str | None:
    """Atomically claim the oldest queued scraper job (queued -> running).

    Returns the job_id claimed by THIS caller, or None if the platform cap is
    hit or no job is waiting. The compare-and-set on status guarantees that
    with N dispatch loops polling concurrently, each queued job is claimed by
    exactly one worker.

    Deliberately claims at most ONE job per call: both caps are re-checked on
    every call, so a burst of claims can never overshoot a limit even if a
    job finished and freed a slot between the count and the claim.

    Quota-aware claiming (PR2): jobs whose non-admin owner has no allowance
    left today are skipped (staying 'queued') — the dispatch loop re-checks
    every few seconds, so they launch within seconds of the quota reset or
    an admin raise. Admins are exempt. Scanning is bounded to the oldest
    CLAIM_SCAN candidates so a deep backlog of exhausted users can't turn
    each tick into a table scan.
    """
    conn = db.get_db()
    if count_running_scraper_jobs() >= MAX_CONCURRENT_SCRAPER_JOBS:
        return None

    # Lane reservation: while a giant is running, giants wait (see
    # BIG_JOB_TASKS). One DB round-trip; skip when disabled or slot-free.
    giant_running = False
    if BIG_JOB_TASKS > 0:
        row = conn.execute(
            """SELECT 1 FROM jobs
               WHERE job_type='scraper' AND status='running'
                 AND COALESCE(total_tasks, 0) > ? LIMIT 1""",
            (BIG_JOB_TASKS,),
        ).fetchone()
        giant_running = row is not None

    rows = conn.execute(
        """SELECT j.job_id, j.user_id, u.is_admin, COALESCE(j.total_tasks, 0) AS total_tasks
           FROM jobs j LEFT JOIN users u ON u.user_id = j.user_id
           WHERE j.job_type='scraper' AND j.status='queued'
           ORDER BY j.created_at ASC LIMIT ?""",
        (CLAIM_SCAN,),
    ).fetchall()
    if not rows:
        return None

    job_id = None
    for row in rows:
        if giant_running and int(row["total_tasks"] or 0) > BIG_JOB_TASKS:
            continue  # giant lane occupied — keep scanning for an interactive job
        if row["is_admin"]:
            job_id = row["job_id"]
            break
        if db.get_user_available_quota(row["user_id"] or "", is_admin=False) > 0:
            job_id = row["job_id"]
            break
    if job_id is None:
        return None

    cursor = conn.execute(
        """UPDATE jobs SET status='running', updated_at=?
           WHERE job_id=? AND status='queued'""",
        (_now_iso(), job_id),
    )
    conn.commit()
    if cursor.rowcount != 1:
        # Another worker won the race — not an error.
        return None
    return job_id


def safe_copy_csv(src, dst) -> int:
    """Copy a partial-output CSV, repairing a truncated final line.

    A worker death mid-write can leave a partial last line (flushed without
    its newline). csv.DictReader would then mis-parse or duplicate it. This
    copies the file and, if it does not end with a newline, drops the tail.

    Returns the number of bytes written (0 if the source is missing/empty —
    caller treats that as "nothing to carry over").
    """
    import shutil

    if not src.exists() or src.stat().st_size == 0:
        return 0
    shutil.copyfile(src, dst)
    size = dst.stat().st_size
    if size == 0:
        return 0
    with open(dst, "rb") as f:
        f.seek(-1, os.SEEK_END)
        last = f.read(1)
    if last != b"\n":
        # Truncated tail — find the last newline and cut after it.
        with open(dst, "rb") as f:
            data = f.read()
        cut = data.rfind(b"\n")
        with open(dst, "wb") as f:
            f.write(data[: cut + 1] if cut >= 0 else b"")
        logger.info("safe_copy_csv: repaired truncated tail on %s", dst.name)
    return dst.stat().st_size


def _now_iso() -> str:
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat()


def _rss_bytes() -> int:
    """Current RSS in bytes via /proc/self/statm (0 if unreadable)."""
    try:
        with open("/proc/self/statm") as f:
            return int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")
    except Exception:
        return 0


def trim_process_memory() -> int:
    """gc + glibc malloc_trim — returns the number of RSS bytes released.

    The runner is a long-lived single process. A finished mega-job (100K+
    tasks, 500K+ results) leaves Python objects and glibc arenas holding
    hundreds of MB of freed-but-unreturned memory. Under host-wide memory
    pressure the kernel swaps those dead pages out (2026-09-20 incident:
    ~1 GB of the runner sat in swap on the busy /mnt/disk); the next job
    claim then faulted them back in one page at a time and the event loop
    froze for 15+ minutes with two jobs stuck in the queue. Trimming after
    every job (and on each guard tick) keeps the idle runner small so there
    is nothing left to swap.

    Best-effort: never raises; returns 0 when nothing could be measured.
    """
    before = _rss_bytes()
    gc.collect()
    try:
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:
        pass  # non-glibc or restricted — gc.collect() above still ran
    return max(0, before - _rss_bytes())


async def _trim_logged(context: str) -> None:
    """Run trim_process_memory off the event loop; log meaningful releases."""
    freed = await asyncio.to_thread(trim_process_memory)
    if freed > 10 * 1024 * 1024:
        logger.info("Dispatch: %s — released %.0f MB RSS back to the OS", context, freed / 1048576)


# Handle to the in-flight background trim, if any. The dispatch loop schedules
# trims as detached tasks (NOT awaited inline): awaiting a real gc.collect()
# inline delayed the next claim by hundreds of ms on a loaded interpreter —
# and claim latency is exactly what the 2026-09-20 incident was about.
_trim_task: "asyncio.Task[None] | None" = None


def _schedule_trim(context: str) -> None:
    """Start a background trim unless one is already running (best-effort)."""
    global _trim_task
    try:
        if _trim_task is not None and not _trim_task.done():
            return
        _trim_task = asyncio.create_task(_trim_logged(context))
    except RuntimeError:
        pass  # no running loop (defensive — callers are always in one)


async def dispatch_loop(
    launch: Callable[[str], Awaitable[None]],
    poll_seconds: float = DISPATCH_POLL_SECONDS,
    per_worker_cap: int = SCRAPER_JOBS_PER_WORKER,
) -> None:
    """Per-worker dispatch loop: claim queued jobs and launch their runners.

    Started once per worker from main.py lifespan (guarded by the same env
    flag as the other boot-time loops so pytest boots never run it). Each
    claim is launched as an independent asyncio task so the loop keeps
    polling; the per-worker cap bounds how many this process hosts at once.
    """
    in_flight: set[asyncio.Task] = set()
    while True:
        try:
            alive_before = len(in_flight)
            in_flight = {t for t in in_flight if not t.done()}
            if len(in_flight) < alive_before:
                # A hosted job just finished — give its freed arenas back to
                # the OS now, before the runner goes idle and host memory
                # pressure swaps them out (2026-09-20 swap-freeze RCA).
                # Detached: never delays the next claim (see _schedule_trim).
                _schedule_trim("job finished")
            if len(in_flight) < per_worker_cap:
                job_id = claim_next_queued_scraper_job()
                if job_id:
                    logger.info(
                        "Dispatch: claimed queued scraper job %s (%d/%d on this worker)",
                        job_id, len(in_flight) + 1, per_worker_cap,
                    )
                    task = asyncio.create_task(launch(job_id))
                    in_flight.add(task)
        except asyncio.CancelledError:
            for t in in_flight:
                t.cancel()
            raise
        except Exception as exc:
            logger.warning("Dispatch tick failed (non-fatal): %s", exc)
        await asyncio.sleep(poll_seconds)


async def runtime_guard_loop(interval_seconds: float = GUARD_POLL_SECONDS) -> None:
    """Reap stale-running scraper jobs and auto-resume the freshly abandoned.

    The boot-time reaper only runs when a worker (re)starts; under steady
    state a frozen worker's jobs would sit 'running' until the next worker
    recycle (up to ~30 min). This loop applies the exact same heartbeat-aware
    rule every minute, then hands freshly-abandoned jobs to auto-resume —
    total detection-to-restart latency ~2 minutes, forever.

    Started per worker from main.py lifespan. Safe to run in all 4 workers:
    the reaper's UPDATE is idempotent (status guard) and auto-resume uses an
    atomic claim (see shared/auto_resume.py).
    """
    while True:
        try:
            from scraper import routes as scraper_routes
            from shared.auto_resume import maybe_auto_resume_scraper_jobs
            from enrichment import routes as enrichment_routes

            scraper_routes.cleanup_stale_jobs()
            # Enrichment ghost reap (2026-12-05): cleanup_stale_jobs for
            # enrichment jobs ran ONLY at web-worker boot, so a dead
            # enrichment job could sit status='running' with a stale
            # heartbeat until some worker happened to recycle (observed
            # 16h, job 5abf6e41 → three stale_jobs alerts). Heartbeat rule
            # is identical (>2min = dead). Reap-only — enrichment
            # auto-resume deliberately stays on the web-worker boot path
            # (enrichment pipelines run in web workers, not the runner).
            enrichment_routes.cleanup_stale_jobs()
            await maybe_auto_resume_scraper_jobs()
            # PR3 (2026-12-04): continue quota-paused jobs once allowance
            # exists (post-reset or after an admin raise).
            from shared.auto_resume import maybe_continue_quota_paused_jobs
            await maybe_continue_quota_paused_jobs()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Scraper guard tick failed (non-fatal): %s", exc)
            # 2026-11-05: a BUSY error here means this thread's conn may be
            # wedged (holding shm locks for the process lifetime → every
            # later write fails; on 2026-11-04 the runner stayed wedged 9h
            # and only a restart fixed it). Recycling gives the runner a
            # ~2-minute self-heal: the next tick reconnects fresh.
            if db.is_busy_error(exc):
                db.recycle_db(f"guard tick busy error: {exc}")
        # Shrink idle bloat every tick so a post-job memory peak can't linger
        # into swap during long idle stretches between jobs.
        _schedule_trim("guard tick")
        await asyncio.sleep(interval_seconds)
