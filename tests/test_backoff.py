"""The retry delay curve.

Pure arithmetic, so no Redis needed. Every case draws repeatedly, because the jitter
means a single draw proves nothing about the range.
"""

import pytest

from app.worker import JITTER_SECONDS, MAX_BACKOFF_SECONDS, backoff_delay

DRAWS = 60


@pytest.mark.parametrize("attempts, base", [(1, 1), (2, 2), (3, 4), (4, 8), (5, 16)])
def test_delay_doubles_with_each_attempt(attempts, base):
    for _ in range(DRAWS):
        assert base <= backoff_delay(attempts) < base + JITTER_SECONDS


@pytest.mark.parametrize("attempts", [6, 7, 10, 50, 200])
def test_delay_is_capped(attempts):
    """Without the cap, attempt 10 would wait 512 seconds and the job would vanish."""
    for _ in range(DRAWS):
        delay = backoff_delay(attempts)
        assert MAX_BACKOFF_SECONDS <= delay < MAX_BACKOFF_SECONDS + JITTER_SECONDS


def test_cap_starts_at_the_right_attempt():
    """2**4 is 16 and still under the cap; 2**5 is 32 and over it."""
    assert backoff_delay(5) < MAX_BACKOFF_SECONDS
    assert backoff_delay(6) >= MAX_BACKOFF_SECONDS


def test_delay_is_jittered():
    """The whole point of the jitter is that simultaneous failures spread out.

    If it were ever dropped, every draw would collapse onto the same value and a
    thousand jobs failing together would retry in the same instant.
    """
    draws = {backoff_delay(1) for _ in range(300)}
    assert len(draws) > 250, "delays are barely varying -- is the jitter still applied?"
