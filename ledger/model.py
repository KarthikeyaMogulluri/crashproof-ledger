"""The synthetic world, defined as pure functions of an event's global number.

Every attribute of event number ``g`` (its kind, merchant, amount, time, whether it is
broken, and which payment a refund points at) is computed from ``g`` and the seed alone.
Nothing is stored between files. That gives three things:

* The generator can write file 57 without having written files 0-56.
* A duplicate is just the same ``g`` emitted again, so it is byte-for-byte the same event.
* The expected answer (the "bank file") is computed from the id range directly, by code
  that never looks at what the pipeline does. If the two agree, it is not because they
  share logic.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np

U64 = np.uint64
ID_BASE = 1_000_000_000_000  # event ids look like 1000000000042
# 2026-01-01T00:00:00+05:30 expressed in epoch milliseconds (UTC)
BASE_MS = 1_767_205_800_000
DAY_MS = 86_400_000
IST_OFFSET_MS = 19_800_000  # +05:30

# Field-level defects. 0 means the row is fine.
BAD_NONE = 0
BAD_NEG_AMOUNT = 1       # amount <= 0
BAD_NULL_AMOUNT = 2      # amount missing
BAD_KIND = 3             # unknown event kind
BAD_MERCHANT = 4         # empty merchant id
BAD_TIME = 5             # timestamp that is not a real time
BAD_FRACTION_AMOUNT = 6  # 123.5 paise does not exist
BAD_NO_ID = 7            # event_id missing
N_BAD_TYPES = 7

SAFE_PAYMENT_PREFIX = 1000  # the first ids are always payments, so every refund has a parent


def mix(x: np.ndarray, salt: int) -> np.ndarray:
    """splitmix64 finaliser: a fast, well-mixed hash of a uint64 array."""
    with np.errstate(over="ignore"):
        z = x.astype(U64) + U64((salt * 0x9E3779B97F4A7C15) & 0xFFFFFFFFFFFFFFFF)
        z = (z ^ (z >> U64(30))) * U64(0xBF58476D1CE4E5B9)
        z = (z ^ (z >> U64(27))) * U64(0x94D049BB133111EB)
        return z ^ (z >> U64(31))


@dataclass(frozen=True)
class World:
    seed: int
    n_events: int        # unique events in the whole run
    n_files: int
    n_days: int
    n_merchants: int

    @property
    def per_file(self) -> int:
        return self.n_events // self.n_files

    def _h(self, g: np.ndarray, salt: int) -> np.ndarray:
        return mix(g.astype(U64) ^ U64(self.seed * 0x1000003 & 0xFFFFFFFFFFFFFFFF), salt)

    # ---- kind -----------------------------------------------------------------
    def is_refund(self, g: np.ndarray) -> np.ndarray:
        r = (self._h(g, 1) % U64(100)) < U64(8)
        return r & (g >= SAFE_PAYMENT_PREFIX)

    # ---- payments -------------------------------------------------------------
    def pay_merchant(self, g: np.ndarray) -> np.ndarray:
        return (self._h(g, 2) % U64(self.n_merchants)).astype(np.int64)

    def pay_amount(self, g: np.ndarray) -> np.ndarray:
        return (U64(100) + self._h(g, 3) % U64(4_999_901)).astype(np.int64)

    # ---- refunds --------------------------------------------------------------
    def refund_parent(self, g: np.ndarray) -> np.ndarray:
        """Global number of the payment a refund points at.

        Mostly an earlier payment. A few point at a payment that is delivered LATER
        (the refund overtakes its payment), and a few point at nothing at all.
        """
        g = g.astype(np.int64)
        look = np.minimum(g, 2_000_000).astype(U64)
        look = np.maximum(look, U64(1))
        cand = g - 1 - (self._h(g, 4) % look).astype(np.int64)
        cand = np.maximum(cand, 0)
        for _ in range(64):
            r = self.is_refund(cand)
            if not r.any():
                break
            cand = np.where(r, cand - 1, cand)

        future = (self._h(g, 5) % U64(1000)) < U64(3)
        fwd = g + 1 + (self._h(g, 6) % U64(max(self.per_file, 2))).astype(np.int64)
        for _ in range(64):
            r = self.is_refund(np.minimum(fwd, self.n_events - 1)) & (fwd < self.n_events)
            if not r.any():
                break
            fwd = np.where(r, fwd + 1, fwd)
        future &= fwd < self.n_events
        cand = np.where(future, fwd, cand)

        orphan = (self._h(g, 7) % U64(2000)) == U64(0)
        cand = np.where(orphan, self.n_events + 1_000_000_000 + g, cand)
        return cand

    def refund_fields(self, g: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """(parent, merchant, amount) for refund events."""
        parent = self.refund_parent(g)
        exists = parent < self.n_events
        p = np.where(exists, parent, 0)
        p_amt = self.pay_amount(p)
        p_mer = self.pay_merchant(p)
        pct = (U64(1) + self._h(g, 8) % U64(100)).astype(np.int64)
        amount = np.maximum(p_amt * pct // 100, 1)
        exceeds = (self._h(g, 9) % U64(1000)) == U64(0)
        amount = np.where(exceeds, p_amt + 1 + (self._h(g, 14) % U64(1000)).astype(np.int64), amount)
        wrong_mer = (self._h(g, 10) % U64(1500)) == U64(0)
        merchant = np.where(wrong_mer, (p_mer + 1) % self.n_merchants, p_mer)
        # an orphan still needs some plausible merchant and amount
        merchant = np.where(exists, merchant, self.pay_merchant(g))
        amount = np.where(exists, amount, self.pay_amount(g))
        return parent, merchant, amount

    # ---- defects and time -----------------------------------------------------
    def bad_type(self, g: np.ndarray) -> np.ndarray:
        h = self._h(g, 11)
        is_bad = (h % U64(2000)) < U64(3)
        which = (1 + (h >> U64(20)) % U64(N_BAD_TYPES)).astype(np.int8)
        return np.where(is_bad, which, np.int8(0)).astype(np.int8)

    def file_of(self, g: np.ndarray) -> np.ndarray:
        return np.minimum(g // self.per_file, self.n_files - 1)

    def ts_ms(self, g: np.ndarray) -> np.ndarray:
        g = g.astype(np.int64)
        day = self.file_of(g) * self.n_days // self.n_files
        late = (self._h(g, 13) % U64(100)) == U64(0)
        back = (1 + (self._h(g, 15) % U64(5))).astype(np.int64)
        day = np.where(late, np.maximum(day - back, 0), day)
        ms = (self._h(g, 12) % U64(DAY_MS)).astype(np.int64)
        return BASE_MS + day * DAY_MS + ms

    # ---- everything at once ---------------------------------------------------
    def events(self, g: np.ndarray) -> dict[str, np.ndarray]:
        g = g.astype(np.int64)
        refund = self.is_refund(g)
        merchant = self.pay_merchant(g)
        amount = self.pay_amount(g)
        txn = g.copy()
        if refund.any():
            rg = g[refund]
            parent, r_mer, r_amt = self.refund_fields(rg)
            merchant[refund] = r_mer
            amount[refund] = r_amt
            txn[refund] = parent
        return {
            "g": g,
            "event_id": g + ID_BASE,
            "txn_id": txn + ID_BASE,
            "kind": refund.astype(np.int8),  # 0 payment, 1 refund
            "merchant": merchant,
            "amount": amount,
            "ts_ms": self.ts_ms(g),
            "bad": self.bad_type(g),
        }
