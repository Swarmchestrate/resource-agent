"""Private ranking with count-aware offers (host count > 1)."""

import logging
import sys
from pathlib import Path
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "ipfe_resource_ranking"))

from private_protocol import TrustedKeyGenerator  # noqa: E402
from ra_base import ResourceAgent  # noqa: E402


def instance(offer_id, energy):
    return {
        "ids": {"ra_id": "ra", "ms_id": "details", "offer_id": offer_id,
                "res_type": "edge", "provider_id": "edge"},
        "characteristics": {"energy.consumption": energy, "host.bandwidth": 100,
                            "latency": 1, "pricing.cost": 5},
    }


def make_agent(registry):
    agent = object.__new__(ResourceAgent)
    agent.ra_id = "ra"
    agent.logger = logging.getLogger("private-ranking-count")
    agent.capreg = Mock()
    agent.capreg.resource_offer_query_all.return_value = registry
    return agent


def public_context():
    material = TrustedKeyGenerator().issue_job(
        "count-job", {"reliability": 1, "energy": 1, "bandwidth": 1,
                      "price": 1, "latency": 1})
    return material["public_context"]


def test_every_instance_of_a_count_aware_offer_is_encrypted():
    offers = {"details": {"offer-set": [instance("i-1", 10), instance("i-2", 20)]}}
    agent = make_agent(offers)
    protected = agent._encrypt_resource_offers("count-job", offers, public_context())
    instances = protected["details"]["offer-set"]
    assert len(instances) == 2
    for item in instances:
        assert "characteristics" not in item
        assert "encrypted_qos" in item
        assert item["private_ranking"]["key_id"]


def test_local_offer_resolves_an_instance_inside_a_count_aware_offer():
    registry = {"details": {"offer-set": [instance("i-1", 10), instance("i-2", 20)]}}
    agent = make_agent(registry)
    offer = agent._local_offer("count-job", "details", "i-2")
    assert offer["ids"]["offer_id"] == "i-2"
    assert offer["ids"]["registry_offer_id"] == "offer-set"
    assert offer["characteristics"]["energy.consumption"] == 20


def test_local_offer_still_resolves_a_single_offer_by_id():
    registry = {"details": {"i-1": instance("i-1", 10)}}
    agent = make_agent(registry)
    assert agent._local_offer("count-job", "details", "i-1")["ids"]["offer_id"] == "i-1"
