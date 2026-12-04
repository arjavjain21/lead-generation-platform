"""Pre-dispatch quota capacity gate for non-admin scraper runs (PR2, 2026-12-04).

The crawler acquires capacity BEFORE each scraper.tech request through this
gate, so a user's daily allowance can never be overshot collectively by
concurrent jobs on different workers: every spent unit lives inside an
atomically-claimed window (db.claim_quota_capacity, BEGIN IMMEDIATE), and
windows are claimed lazily in chunks (default 25) to keep write volume at
~1/25th of per-request claiming.

Lifecycle:
    acquire(n)   → hand out n units from the in-memory balance; refill from
                   the DB window when empty. Returns False when the user's
                   allowance for today is exhausted (runner pauses the job).
    settle(...)  → runs INSIDE the task-checkpoint transaction (same thread,
                   caller's connection) recording per-attempt outcomes.
    release()    → clean finalize: refund claimed-but-unsettled units.
    reconcile()  → crash recovery (PR3): refund as *uncertain*.

Thread/loop notes: claim/release run in worker threads via asyncio.to_thread
(standalone transactions on that thread's connection); settle is synchronous
on the runner's thread so it joins the checkpoint commit atomically.
"""

from __future__ import annotations

import asyncio
import logging
import os

from shared import db

logger = logging.getLogger(__name__)

# Window size: claimed chunks of the daily allowance. Trade-off: smaller =
# finer crash forfeit bound; larger = fewer BEGIN IMMEDIATE round-trips.
QUOTA_WINDOW = int(os.getenv("QUOTA_WINDOW", "25"))


class QuotaGate:
    """Per-run capacity gate. Construct only for non-admin jobs."""

    def __init__(self, user_id: str, job_id: str, window: int = QUOTA_WINDOW):
        self.user_id = user_id
        self.job_id = job_id
        self.window = max(1, window)
        self.balance = 0          # units handed to the crawler, not yet settled
        self.claimed_total = 0    # units booked from the daily allowance
        self.settled_total = 0    # units settled at task outcomes
        self.exhausted = False    # allowance hit — crawl should stop scheduling
        # Serializes window claims: the crawler runs 8 tasks concurrently and
        # every task charges pre-dispatch — without the lock, sibling acquires
        # race on balance=0, fire redundant claims, and a claim that returns 0
        # (because the FIRST claimant already took the remaining allowance)
        # wrongly flags exhaustion mid-run. Found live by the 2026-12-04
        # quota drill (job paused at 5/15 with 2 window units still in hand).
        self._claim_lock = asyncio.Lock()

    async def acquire(self, units: int = 1) -> bool:
        """Reserve ``units`` before dispatching API requests.

        Returns False when today's allowance is exhausted — callers must stop
        scheduling further tasks (they will run after the next reset).
        """
        async with self._claim_lock:
            while self.balance < units and not self.exhausted:
                granted = await asyncio.to_thread(
                    db.claim_quota_capacity, self.user_id, self.job_id, self.window
                )
                if granted <= 0:
                    self.exhausted = True
                    break
                self.balance += granted
                self.claimed_total += granted
            if self.balance < units:
                return False
            self.balance -= units
            return True

    def settle_snapshot(self, attempts: int) -> int:
        """Fold settled attempts into the running totals (checkpoint path).

        Called synchronously from on_progress AFTER write_task_checkpoint
        committed; returns the attempts delta for logging.
        """
        self.settled_total += attempts
        return attempts

    def unused_claimed(self) -> int:
        return max(0, self.claimed_total - self.settled_total)

    async def release(self) -> int:
        """Clean finalize — refund the unused tail of the last window."""
        refunded = await asyncio.to_thread(
            db.release_quota_capacity, self.user_id, self.job_id, False
        )
        if refunded:
            logger.info(
                "Quota gate %s: released %d unused units (claimed=%d settled=%d)",
                self.job_id[:8], refunded, self.claimed_total, self.settled_total,
            )
        return refunded

    async def reconcile(self) -> int:
        """Crash recovery — refund unearned units marked uncertain (PR3)."""
        refunded = await asyncio.to_thread(
            db.release_quota_capacity, self.user_id, self.job_id, True
        )
        if refunded:
            logger.info(
                "Quota gate %s: reconciled %d uncertain units after abnormal end",
                self.job_id[:8], refunded,
            )
        return refunded
