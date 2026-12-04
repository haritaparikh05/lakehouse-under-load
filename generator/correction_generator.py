"""
Step 9: wraps NexmarkGenerator to also emit late-arriving BidCorrection
events for a small fraction of previously-sent bids.

Kept as a separate wrapper rather than editing NexmarkGenerator directly --
Q2/Q3/Q5 and all three sinks already depend on NexmarkGenerator's exact
existing behavior (verified in Steps 4-8), and this feature is specific
to Step 9's correction/compaction stress test.
"""
import random
import time
from collections import deque
from typing import Optional

from generator.nexmark_generator import NexmarkGenerator
from generator.schema import BidCorrection

RECENT_BIDS_WINDOW_SIZE = 500


def _now_ms() -> int:
    return int(time.time() * 1000)


class CorrectionNexmarkGenerator:
    def __init__(self, seed: Optional[int] = None, correction_probability: float = 0.05):
        self._base = NexmarkGenerator(seed=seed)
        # Separate RNG stream for correction decisions so enabling/disabling
        # corrections doesn't change the base person/auction/bid sequence.
        self._rng = random.Random(seed + 1 if seed is not None else None)
        self._recent_bids: deque = deque(maxlen=RECENT_BIDS_WINDOW_SIZE)
        self._correction_probability = correction_probability

    def next_event(self):
        """Same (topic, event_dict) contract as NexmarkGenerator.next_event()."""
        topic, event = self._base.next_event()
        if topic == "bid":
            self._recent_bids.append((event["auction"], event["bidder"], event["date_time"]))
        return topic, event

    def maybe_generate_correction(self) -> Optional[BidCorrection]:
        """Independently, with low probability, correct a recently-sent bid.

        Returns None most calls -- corrections are meant to be a thin
        trickle of late-arriving traffic, not a fixed fraction of volume.
        """
        if not self._recent_bids:
            return None
        if self._rng.random() > self._correction_probability:
            return None

        target_auction, target_bidder, target_date_time = self._rng.choice(self._recent_bids)
        if self._rng.random() < 0.5:
            return BidCorrection(
                target_auction=target_auction,
                target_bidder=target_bidder,
                target_date_time=target_date_time,
                correction_type="update",
                new_price=self._rng.randint(100, 10000),
                date_time=_now_ms(),
            )
        return BidCorrection(
            target_auction=target_auction,
            target_bidder=target_bidder,
            target_date_time=target_date_time,
            correction_type="retract",
            new_price=None,
            date_time=_now_ms(),
        )
