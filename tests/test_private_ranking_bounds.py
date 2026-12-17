import sys
from pathlib import Path

import pytest


pytest.importorskip("mife")
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "ipfe_resource_ranking"))

from private_protocol import TrustedKeyGenerator, encode_utilities  # noqa: E402
from ra_base import PRIVATE_RANKING_BOUNDS  # noqa: E402


PRIORITIES = {"reliability": 1, "latency": 1, "energy": 1, "bandwidth": 1, "price": 1}


def utilities(price, bounds):
    context = TrustedKeyGenerator().issue_job(
        "bounds-test", PRIORITIES, bounds=bounds
    )["public_context"]
    values = {"reliability": 0.0, "energy": 0.1, "bandwidth": 1000.0, "latency": 1.0, "price": price}
    return list(encode_utilities(values, context))


def test_default_bounds_tie_on_small_price_difference():
    assert utilities(0.0472, None) == utilities(0.042, None)


def test_hub_bounds_keep_small_price_difference():
    medium = utilities(0.0472, PRIVATE_RANKING_BOUNDS)
    small = utilities(0.042, PRIVATE_RANKING_BOUNDS)
    assert medium[-1] < small[-1]
