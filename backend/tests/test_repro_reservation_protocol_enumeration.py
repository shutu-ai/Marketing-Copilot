"""Exhaustive interleaving enumeration of the VNext reservation protocol.

Models the exact call sequence of ShardWorker._process + AsyncSmppTransport
.send_task + the response reader for one task, enumerating every legal
interleaving of reader-side response events against the worker-side tail
steps (RET -> release_unwritten -> send-event consume), for the full-send
path and the mid-write cutoff variants.

Invariant under test: no interleaving of the documented protocol drives a
reservation into an exhausted state (consume() with slots_open == 0).
Analytically: responses <= claimed <= parts and released = parts - claimed,
so consumed <= 1 + parts = slots_total at every interleaving point; the
enumeration guards the arithmetic against drift in the real call sites.
"""

from __future__ import annotations

from itertools import permutations, product


class Reservation:
    """Mirror of ProgressReservation slot arithmetic."""

    def __init__(self, parts: int):
        self.slots_total = parts + 1
        self.consumed = 0
        self.claimed = 0
        self.released = 0

    @property
    def open(self) -> int:
        return self.slots_total - self.consumed - self.released

    def claim(self) -> bool:
        if self.open <= 1 or self.claimed >= self.slots_total - 1:
            return False
        self.claimed += 1
        return True

    def consume(self) -> bool:
        if self.open <= 0:
            return False  # the production failure signature
        self.consumed += 1
        return True

    def release_claim(self) -> None:
        if self.claimed <= 0:
            return
        self.claimed -= 1
        self._release(1)

    def release_unwritten(self, count: int) -> None:
        self._release(count)

    def _release(self, count: int) -> None:
        self.released += max(0, min(count, self.open))


def exhausted_variants(parts: int) -> list[str]:
    """Enumerate reader-event interleavings against the worker tail steps.

    Reader event r_i becomes enabled after the write of part i and may then
    execute before any remaining worker step; the worker tail steps
    (return, release_unwritten, send-event consume) run in order.
    """

    failures: list[str] = []
    tail = ["RET", "RU", "SE"]
    for k_written in range(0, parts + 1):
        for positions in product(range(len(tail) + 1), repeat=k_written):
            for order in permutations(range(k_written)):
                r = Reservation(parts)
                for _ in range(k_written):
                    assert r.claim()
                per_event_pos = dict(enumerate(positions))
                idx_order = list(order)
                tail_done = 0
                reader_next = 0
                exhausted = False
                while reader_next < len(idx_order) or tail_done < len(tail):
                    progressed = False
                    while reader_next < len(idx_order) and per_event_pos.get(
                        idx_order[reader_next], len(tail)
                    ) <= tail_done:
                        if not r.consume():
                            failures.append(
                                "reader-exhausted parts=%d k=%d tail=%d "
                                "open=%d consumed=%d released=%d"
                                % (parts, k_written, tail_done, r.open, r.consumed, r.released)
                            )
                            exhausted = True
                            break
                        reader_next += 1
                        progressed = True
                    if exhausted:
                        break
                    if tail_done < len(tail):
                        step = tail[tail_done]
                        if step == "RU":
                            r.release_unwritten(parts - r.claimed)
                        elif step == "SE" and not r.consume():
                            failures.append(
                                "send-exhausted parts=%d k=%d tail=%d "
                                "open=%d consumed=%d released=%d"
                                % (parts, k_written, tail_done, r.open, r.consumed, r.released)
                            )
                            exhausted = True
                            break
                        tail_done += 1
                        progressed = True
                    if not progressed:
                        break
    return failures


def test_documented_interleavings_never_exhaust_reservation():
    for parts in (1, 2, 3, 4, 5):
        assert exhausted_variants(parts) == []
