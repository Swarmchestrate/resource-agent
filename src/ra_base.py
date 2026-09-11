"""
Base Resource Agent (RA) implementation
Handles P2P communication and resource matching
"""
#import
# unused imports removed


            
#import random

import asyncio
import base64
from email.mime import message
from fileinput import filename
import os as _os
from random import random
import shutil as _shutil
import json
import logging
import re
import sys
import threading
import yaml
import time
import requests
import copy
from datetime import datetime

from http.client import responses
import numpy as np
from typing import Dict, Any, Optional, List
from pathlib import Path
from itertools import product

# Swarmchestrate library imports
from swchp2pcom import SwchPeer
from cluster_builder import Swarmchestrate
from sardou import Sardou

# IPFE private ranking (submodule)
_IPFE_DIR = Path(__file__).resolve().parent.parent / "ipfe_resource_ranking"
if str(_IPFE_DIR) not in sys.path:
    sys.path.insert(0, str(_IPFE_DIR))
from private_protocol import decrypt_combination_scores, encrypt_offer_values

# TOSCA evaluation functions
from capability_evaluator import can_fulfill_requirement, get_matching_instances

# RA utility functions
from dotenv import load_dotenv
from utility import dict_to_yaml as write_yaml
from utility import validate_microservice_names
from utility import extract_qos_priorities as get_qos_priorities
from utility import generate_tosca_configmap as write_tosca_configmap
from utility import generate_swarm_configmap as write_swarm_configmap
from utility import generate_simdata_configmap as write_simdata_configmap
#from utility import get_resource_capacity as get_resource_capacity

from trust_store import TrustStore

# KB
from kb_client import KBClient

#cap-lib-Done:
from swch_capreg import SwChCapacityRegistry
# capreg.initialize_capacity_from_file("sztaki-capacity-raw.yaml")
#




class StageLogFormatter(logging.Formatter):
    """Abbreviate capability and application IDs in stage log headers."""

    def formatMessage(self, record):
        display_record = copy.copy(record)
        header, separator, body = record.message.partition("]")
        if header.startswith("[STAGE=") and separator:
            def shorten(match):
                kind, identifier = match.groups()
                prefix = "CAP" if kind == "CAP" else "app"
                suffix = identifier.replace("-", "")[-4:]
                return f"{prefix}-xxx-{suffix}"

            header = re.sub(r"\b(CAP|APP)=([^\s\]]+)", shorten, header)
            display_record.message = header + separator + body
        return super().formatMessage(display_record)


class ResourceAgent:
    """Resource Agent for evaluating and responding to resource requests"""

    def __init__(self, config_file: str, capacity_file: Optional[str] = None):
        """Initialize Resource Agent with configuration files"""
        self.resource_lock = threading.Lock() # lock for synchronizing access to shared resource data structures
        self.config_file = config_file
        self.capacity_file = capacity_file
        self.config = self._load_config(config_file)
        self.dry_run = self.config.get('dry_run', False)

        self.deployment_lock = threading.RLock()
        self.pending_deployments = {}
        self.sa_deployment_contexts = {}
        self.deletion_lock = threading.RLock()
        self.pending_deletions = {}
        self.deleted_jobs = set()
        self.job_tosca = {} # store the tosca of each job [job_id]
        self.job_states = {} # store the state of each job [job_id]{state: xxx}
        self.job_responses = {} # store the resource responses from RAs for each job [job_id][ra_id]
        self.job_clients = {} # store the client_id for each job [job_id]
        self.job_capreg_allocated = {} # store the allocated job IDs for each job [job_id]
        self.private_ranking_jobs = {} # Hub-only functional keys and public contexts
        self.private_ranking_public = {} # public encryption context received per job

        self.master_info = {} # store the master info for each job [job_id]{ip, port, k3s_token}
        self.job_offers = {} # job_offer stores the offer that fulfills a job request [job_id][]
        self.lead_resource = {} # store the lead resource RA for each job [job_id]=ra_id
        self.tosca = {} # store the Sardou tosca object for each job [job_id]
    
        # Extract configuration values
        self.ra_id = self.config.get('RA_id')
        # Ze: add DID, this is the digital ID for the CDT
        self.ra_cap_id = self.config.get('cap_id')
        self.universe_id = self.config.get('universe_id')
        self.api_port = self.config.get('api_port')
        self.p2p_port = self.config.get('p2p_port')
        self.domain = self.config.get('domain', '0.0.0.0')
        self.bootstrap_peers = self.config.get('bootstrap_peers', [])
        self.credentials = self.config.get('credentials', {})
        self.hub_ra_ip = self.config.get('hub_ra_ip', '')
        self.trust_store = TrustStore()
        self.tkg_url = _os.getenv(
            "IPFE_TKG_URL",
            _os.getenv("IPFE_AUTHORITY_URL", "http://trusted-key-generator:8000"),
        ).rstrip("/")

        # Setup logging
        load_dotenv()
        self.capacity_dump_enabled = self._setting_enabled(
            "RA_CAPACITY_DUMP", self.config.get("capacity_dump", False))
        self._setup_logging()
        self.logger.info("[STAGE=INIT RA=%s CAP=%s] Initialisation started",
                         self.ra_id, self.ra_cap_id or "unset")
        self.logger.debug("[STAGE=INIT RA=%s] Dry-run mode: %s",
                          self.ra_id, self.dry_run)



    ########
    # CDT
    ########
    # CDT may come from two sources: 1) KB 2) local file
    # Always try KB first if not found then try local file
    # if self.ra_did:
    #       download from KB
    #       verify CDT's DID with the provided did
    #       if ok:
    #           capacity load
    #       else:
    #           log error 
    #           if capacity_file:
    #               load from capacity_file
    #           else:
    #               log error terminate
    # else:
    #      if capacity_file:
    #          load from capacity_file
    #      else:
    #           log error terminate
    ########


        if self.ra_cap_id:
            self.logger.info("[STAGE=INIT RA=%s CAP=%s] Resolving CDT", self.ra_id, self.ra_cap_id)
            download = KBClient.download_CDT_from_KB(self.ra_cap_id)
            if download["success"]:
                self.logger.info("[STAGE=INIT RA=%s CAP=%s] CDT downloaded from OptimusDB: %s",
                                 self.ra_id, self.ra_cap_id, download['filename'])
                self.logger.debug("[STAGE=INIT RA=%s CAP=%s] CDT content: %s",
                                  self.ra_id, self.ra_cap_id, download['data'])
                # Ze: downloaded data is dict
                parsed_capacity = download['data']
                # Ze-DONE: capacity_content
                capacity_content = yaml.safe_dump(parsed_capacity, sort_keys=False)
                # Ze-DONE: save the downloaded CDT to local file
                with open(f"cdt_{self.ra_cap_id}_tmp.yaml", "w") as f:
                    f.write(capacity_content)
                self.capacity_file = f"cdt_{self.ra_cap_id}_tmp.yaml"
                # Ze-DONE: CDT should have a CAP ID field, and tosca could fetch it
                cdt = Sardou(self.capacity_file)
                cap_id_in_cdt = cdt.get_cap_id()
                # Ze-DONE: verify the downloaded CDT's CAP ID with the provided cap_id
                if cap_id_in_cdt != self.ra_cap_id:
                    self.logger.error(f"RA-{self.ra_id}: CDT {self.ra_cap_id} CAP ID mismatch: {cap_id_in_cdt}")
                    raise Exception(f"RA-{self.ra_id}: CDT {self.ra_cap_id} CAP ID mismatch: {cap_id_in_cdt}")
                else:
                    self.logger.info("[STAGE=INIT RA=%s CAP=%s] CDT CAP ID verified",
                                     self.ra_id, self.ra_cap_id)
            # Ze-DONE: no online resource then we go for offline submitted by the user
            else:
                self.logger.error(f"RA-{self.ra_id}: Download from OptimusDB failed: {download['error']}, the CDT file may not exist in OptimusDB, try finding from local input and uploading it to OptimusDB")
                if self.capacity_file:
                    with open(self.capacity_file) as stream:
                        try:
                            capacity_content = stream.read()
                        except yaml.YAMLError as exc:
                            self.logger.exception("[STAGE=INIT RA=%s] Failed reading local CDT", self.ra_id)
                    parsed_capacity = yaml.safe_load(capacity_content)
                    upload = KBClient.upload_CDT_to_KB(self.ra_cap_id, parsed_capacity)
                    if upload["success"]:
                        self.logger.info(f"RA-{self.ra_id}: {upload['filename']} uploaded successfully to OptimusDB")
                    else:
                        self.logger.error(f"RA-{self.ra_id}: Upload to OptimusDB failed: {upload['error']}")
                else:
                    self.logger.error(f"RA-{self.ra_id}: No capacity_file specified, cannot load CDT")
                    raise Exception("No capacity_file specified, cannot load CDT")
        else:
            self.logger.warning(f"RA-{self.ra_id}: No RA CAP ID specified, trying to load from local capacity_file")
            if self.capacity_file:
                with open(self.capacity_file) as stream:
                    try:
                        capacity_content = stream.read()
                    except yaml.YAMLError as exc:
                        self.logger.exception("[STAGE=INIT RA=%s] Failed reading local CDT", self.ra_id)
                parsed_capacity = yaml.safe_load(capacity_content)
                # Ze: in the case of no cap_id, we upload with ra_id
                upload = KBClient.upload_CDT_to_KB(self.ra_id, parsed_capacity)
                if upload["success"]:
                    self.logger.info(f"RA-{self.ra_id}: {upload['filename']} uploaded successfully to OptimusDB")
                else:
                    self.logger.error(f"RA-{self.ra_id}: Upload to OptimusDB failed: {upload['error']}")
            else:
                self.logger.error(f"RA-{self.ra_id}: No capacity_file specified, cannot load CDT")
                raise Exception("No capacity_file specified, cannot load CDT")

    
        ######
        # CAP-LIB
        ######
        
        self.logger.debug("[STAGE=INIT RA=%s] Initialising capacity registry", self.ra_id)
        self.capreg = SwChCapacityRegistry(self.config.get('RA_id'), logger=self.logger)
        #with open(self.capacity_file) as stream:
        #    try:
        #        capacity_content = stream.read()
        #    except yaml.YAMLError as exc:
        #        print(exc)
        self.capreg.initialize_capacity_by_content(capacity_content)
        self._normalize_network_allow_case()

        self.capacity = self._load_config(capacity_file) if capacity_file else {}
        self.logger.debug("[STAGE=INIT RA=%s] Loaded capacity: %s", self.ra_id, self.capacity)
        self._maybe_dump_capacity("initialised")
        self.logger.info("[STAGE=INIT RA=%s] Initialisation completed", self.ra_id)
        #print(f"[DEBUG] Capacity registry info for RA {self.config.get('RA_id')}:")
        #for key, value in self.capreg.get_capacity_info().items():
        #    print(f"[DEBUG]   {key}: {value}")




        # Extract cluster-builder required values
        # Ze-DONE: these values may not be needed anymore, tosca.get_cluster() function should return these values, but it is not implemented yet
        # Ze-DONE: Maybe these should be defined in the capacity file instead of config file
        #self.ssh_key_path = self.config.get('ssh_key_path', '')
        #self.ssh_user = self.config.get('ssh_user', '')
        #self.aws_ami = self.config.get('aws_ami', '')
        #self.openstack_image_id = self.config.get('openstack_image_id', '')
        #self.openstack_network_id = self.config.get('openstack_network_id', '')
        #self.edge_device_ip = self.config.get('edge_device_ip', '')

        # Initialize P2P communication
        self.peer = None
        self.is_running = False

    def _get_resource_capacity(self, res_id):
        if not self.capacity_file:
            self.logger.warning("No capacity_file specified")
            return None

        with open(self.capacity_file, "r") as f:
            config = yaml.safe_load(f)

        node_types = config.get("node_types", {})
        resource_type = node_types.get(res_id)

        if not resource_type:
            self.logger.warning(f"Resource type {res_id} not found in {self.capacity_file}")
            return None

        host_props = (
            resource_type
            .get("capabilities", {})
            .get("host", {})
            .get("properties", {})
        )

        cpu = host_props.get("num-cpus", {}).get("default", 0)
        memory = host_props.get("mem-size", {}).get("default", 0)

        return cpu, memory
    
    def _load_config(self, config_file: str) -> Dict[str, Any]:
        """Load configuration from YAML file"""
        if not config_file:
            return {}
        try:
            with open(config_file, 'r') as f:
                return yaml.safe_load(f) or {}
        except (FileNotFoundError, yaml.YAMLError) as e:
            logging.error(f"Error loading config {config_file}: {e}")
            return {}

    def _normalize_network_allow_case(self):
        """Lowercase string members of the network explicit allow-lists in the
        parsed capacity registry.

        swchcapreg's expression evaluator lowercases the requirement side of a
        node_filter (e.g. ['ALL', 80] -> ['all', 80]) but compares it against the
        capacity value verbatim. The TOSCA profile injects an uppercase 'ALL'
        sentinel, so 'all' in ['ALL'] is False and every host requirement that
        carries a network allow-list silently fails to match. Normalizing the
        capacity side to lowercase makes the comparison case-insensitive on both
        ends. Non-string entries (port numbers) are left untouched.
        """
        cap = getattr(self.capreg, "capacity", None) or {}
        flavour_groups = []
        if "cloud" in cap and "flavours" in cap.get("cloud", {}):
            flavour_groups.append(cap["cloud"]["flavours"])
        if "edge" in cap and "capacities" in cap.get("edge", {}):
            flavour_groups.append(cap["edge"]["capacities"])

        for flavours in flavour_groups:
            for flavour in flavours.values():
                if not isinstance(flavour, dict):
                    continue
                for key in ("network.explicit-tcp-allow", "network.explicit-udp-allow"):
                    entries = flavour.get(key)
                    if isinstance(entries, list):
                        flavour[key] = [e.lower() if isinstance(e, str) else e for e in entries]

    def _setup_logging(self):
        """Setup logging configuration"""
        configured_level = str(_os.getenv(
            "RA_LOG_LEVEL", self.config.get("log_level", "INFO"))).upper()
        level = getattr(logging, configured_level, logging.INFO)
        logging.basicConfig(
            level=level,
            format='%(asctime)s %(levelname)-7s %(message)s',
            force=True,
        )
        self.logger = logging.getLogger(f"RA-{self.ra_id}")
        for handler in logging.getLogger().handlers:
            handler.setFormatter(StageLogFormatter(
                '%(asctime)s %(levelname)-7s %(message)s'))
        self.logger.setLevel(level)

    @staticmethod
    def _setting_enabled(env_name, configured=False):
        value = _os.getenv(env_name)
        if value is None:
            return configured if isinstance(configured, bool) else str(configured).lower() == "true"
        return value.strip().lower() in {"1", "true", "yes", "on"}

    def _maybe_dump_capacity(self, reason, app_id=None):
        """Dump the full registry only when explicitly enabled."""
        if not getattr(self, "capacity_dump_enabled", False):
            return
        context = f" RA={self.ra_id}" + (f" APP={app_id}" if app_id else "")
        self.logger.info("[STAGE=CAPACITY%s] Capacity snapshot: %s", context, reason)
        self.capreg.dump_capacity_registry_info()

    @classmethod
    def _redact_sensitive(cls, value):
        """Return a log-safe copy of nested configuration data."""
        sensitive = {"k3s_token", "token", "password", "private_key", "secret"}
        if isinstance(value, dict):
            return {key: "<redacted>" if key.lower() in sensitive
                    else cls._redact_sensitive(item) for key, item in value.items()}
        if isinstance(value, list):
            return [cls._redact_sensitive(item) for item in value]
        return value

    def _qos_priorities_for_job(self, job_id):
        qos_priority = get_qos_priorities(self.tosca[job_id].get_qos())
        if qos_priority:
            return {name: float(value) for name, value in qos_priority.items()}
        return {
            "reliability": 1.0,
            "latency": 1.0,
            "energy": 1.0,
            "bandwidth": 1.0,
            "price": 1.0,
        }

    def _create_private_ranking_job(self, job_id):
        """Ask the TKG for public and functional job keys."""
        response = requests.post(
            f"{self.tkg_url}/v1/jobs",
            json={
                "job_id": job_id,
                "qos_priority": self._qos_priorities_for_job(job_id),
            },
            timeout=120,
        )
        response.raise_for_status()
        material = response.json()
        if "public_context" not in material or "functional_key" not in material:
            raise ValueError("Trusted Key Generator returned incomplete key material")
        self.private_ranking_jobs[job_id] = material
        self.private_ranking_public[job_id] = material["public_context"]
        return material["public_context"]

    def _encrypt_resource_offers(self, job_id, offers, public_context):
        """Remove plaintext QoS characteristics and attach one IPFE ciphertext."""
        protected = {}
        for microservice_id, resource_offers in offers.items():
            if not isinstance(resource_offers, dict):
                protected[microservice_id] = resource_offers
                continue
            protected[microservice_id] = {}
            for offer_id, offer in resource_offers.items():
                if not isinstance(offer, dict) or "ids" not in offer or "characteristics" not in offer:
                    protected[microservice_id][offer_id] = offer
                    continue
                characteristics = offer["characteristics"]
                raw_values = {
                    # The TKG replaces this placeholder with its trusted score
                    # before ranking; an RA cannot self-assert reliability.
                    "reliability": 0.0,
                    "energy": float(characteristics.get("energy.consumption", 0)),
                    "bandwidth": float(characteristics.get("host.bandwidth", 0)),
                    "latency": float(characteristics.get("latency", 1)),
                    "price": float(characteristics.get("pricing.cost", 0)),
                }
                public_offer = {
                    key: value for key, value in offer.items()
                    if key != "characteristics"
                }
                public_offer["encrypted_qos"] = encrypt_offer_values(
                    raw_values, public_context
                )
                public_offer["private_ranking"] = {
                    "key_id": public_context["key_id"],
                    "config_id": public_context["config_id"],
                }
                protected[microservice_id][offer_id] = public_offer
        return protected

    def _local_offer(self, job_id, microservice_id, offer_id):
        """Resolve full private offer from this RA's capacity registry."""
        offers = self.capreg.resource_offer_query_all(job_id)
        try:
            return offers[microservice_id][offer_id]
        except KeyError as exc:
            raise ValueError(
                f"Local offer {offer_id} for {microservice_id} is unavailable"
            ) from exc

    def initialize_peer(self):
        """Initialize P2P peer with configuration"""
        try:
            # Create metadata for this RA
            metadata = {
                "peer_type": "RA",
                "ra_id": self.ra_id,
                "universe_id": self.universe_id,
                "provider": self.credentials.get('provider', 'unknown'),
                "api_port": self.api_port
            }

            # Add capacity information if available
            if self.capacity:
                metadata.update({
                    "capacity_id": self.capacity.get('metadata', {}).get('capacity-id'),
                    "resource_provider": self.capacity.get('metadata', {}).get('resource-provider'),
                    "type": self.capacity.get('metadata', {}).get('type')
                })

            # Initialize SwchPeer
            self.peer = SwchPeer(
                peer_id=self.ra_id,
                listen_ip=self.domain,
                listen_port=self.p2p_port,
                public_ip=self.domain,
                public_port=self.p2p_port,
                metadata=metadata
            )

            # Register message handlers
            self._register_message_handlers()

            self.logger.info("[STAGE=INIT RA=%s] P2P peer initialised", self.ra_id)
            self.logger.debug("[STAGE=INIT RA=%s] P2P listen=%s:%s API port=%s",
                              self.ra_id, self.domain, self.p2p_port, self.api_port)

        except Exception as e:
            self.logger.error(f"Failed to initialize peer: {e}")
            raise

    def _update_job_state(self, job_id, new_state):
        # create entry if missing
        if job_id not in self.job_states:
            self.job_states[job_id]["state"] = "Pending"
        # update state
        self.job_states[job_id]["state"] = new_state

    def _register_message_handlers(self):
        """Register handlers for different message types"""
        self.peer.register_message_handler("MSG_JOB_STATUS_QUERY", self._handle_job_status_query)
        self.peer.register_message_handler("MSG_JOB_STATUS_QUERY_ALL", self._handle_job_status_query_all)
    #    self.peer.register_message_handler("MSG_GETSTATE", self._handle_getstate)
        self.peer.register_message_handler("MSG_RESOURCE_QUERY", self._handle_resource_query)
        self.peer.register_message_handler("MSG_HEARTBEAT", self._handle_heartbeat)
        self.peer.register_message_handler("MSG_JOB_SUBMIT", self._handle_job_submit)
        self.peer.register_message_handler("MSG_JOB_DELETE", self._handle_job_delete)
        self.peer.register_message_handler("MSG_JOB_DELETE_ALL", self._handle_job_delete_all)
        self.peer.register_message_handler("MSG_JOB_BROADCAST", self._handle_job_broadcast)
        self.peer.register_message_handler("MSG_RESOURCE_RESPONSE", self._handle_resource_response)
        self.peer.register_message_handler("MSG_SELECTED_OFFER", self._handle_selected_offer)
        self.peer.register_message_handler("MSG_CREATE_RESOURCE", self._handle_create_resource)
        self.peer.register_message_handler("MSG_CREATE_LEAD_RESOURCE", self._handle_create_lead_resource_request)
        self.peer.register_message_handler("MSG_DELETE_JOB_BROADCAST", self._handle_delete_job_broadcast)
        self.peer.register_message_handler("MSG_DELETE_JOB_ACK", self._handle_delete_job_ack)
        self.peer.register_message_handler("MSG_MASTER_FAILED", self._handle_master_failed)
        self.peer.register_message_handler("MSG_RESOURCE_CREATED", self._handle_resource_created)
        self.peer.register_message_handler("MSG_DEPLOY_SA", self._handle_deploy_sa)
        self.peer.register_message_handler("MSG_SA_DEPLOYED", self._handle_sa_deployed)
        #self.peer.register_message_handler("MSG_MASTER_INFO", self._handle_master_info)
        self.peer.register_message_handler("MSG_MASTER_INFO", self._handle_master_info_cb)


    def _clear_job_data(self, job_id):
        # Cancel deployment tracking and discard retained SSH/deployment context.
        if hasattr(self, 'deployment_lock'):
            with self.deployment_lock:
                pending = self.pending_deployments.pop(job_id, None)
                if pending and pending.get('timer'):
                    pending['timer'].cancel()
                self.sa_deployment_contexts.pop(job_id, None)
        for data in (self.job_states, self.job_responses, self.master_info,
                     self.job_clients, self.job_offers, self.lead_resource,
                     self.job_capreg_allocated, self.job_tosca, self.tosca):
            data.pop(job_id, None)
        if hasattr(self, '_offer_rankings'):
            self._offer_rankings.pop(job_id, None)

    def _handle_delete_job_broadcast(self, peer_id: str, message: Dict[str, Any]):
        """Release local resources and acknowledge completion to the hub."""
        job_id = message.get('job_id')
        self.logger.info("[STAGE=DELETION RA=%s APP=%s] Deletion broadcast received from %s",
                         self.ra_id, job_id, peer_id)
        response = {"job_id": job_id, "result": "success"}
        try:
            if not job_id:
                raise ValueError("Missing job_id")
            with self.resource_lock:
                if job_id not in self.deleted_jobs:
                    if message.get('LR_id') == self.ra_id and not self.dry_run:
                        self.logger.info("APP %s: destroying cluster on lead RA %s", job_id, self.ra_id)
                        result = Swarmchestrate(
                            template_dir="templates", output_dir="output"
                        ).destroy(self._get_cluster_name(job_id), dryrun=self.dry_run)
                        if result is False:
                            raise RuntimeError("Cluster destruction failed")
                    # Offers can exist even if this RA never allocated resources.
                    if message.get('LR_id') == self.ra_id and self.dry_run:
                        self.logger.info("APP %s: dry run; skipping cluster destruction", job_id)
                    self.logger.info("APP %s: releasing local capacity and offers", job_id)
                    result = self.capreg.resources_and_offers_destroy_all(job_id)
                    if result is False:
                        raise RuntimeError("Capacity release failed")
                    self.deleted_jobs.add(job_id)
                    # Keep hub routing information until every RA has replied.
                    if job_id not in self.pending_deletions:
                        self._clear_job_data(job_id)
                    self.logger.info("APP %s: local cleanup completed on RA %s", job_id, self.ra_id)
                else:
                    self.logger.info("APP %s: local cleanup already completed; acknowledging again", job_id)
        except Exception as exc:
            self.logger.exception("[STAGE=DELETION RA=%s APP=%s] Application deletion failed",
                                  self.ra_id, job_id)
            response.update(result="failure", message=str(exc))
        if peer_id == self.peer.peer_id:
            self._handle_delete_job_ack(peer_id, response)
        else:
            self.peer.send(peer_id, "MSG_DELETE_JOB_ACK", response)

    def _handle_delete_job_ack(self, peer_id: str, message: Dict[str, Any]):
        with self.deletion_lock:
            job_id = message.get('job_id')
            pending = self.pending_deletions.get(job_id)
            if not pending or peer_id not in pending['remaining']:
                return
            pending['remaining'].remove(peer_id)
            if message.get('result') != 'success':
                pending['errors'].append(f"{peer_id}: {message.get('message', 'Cleanup failed')}")
                self.logger.error("APP %s: deletion failed on %s: %s", job_id, peer_id, message.get('message', 'Cleanup failed'))
            else:
                self.logger.info("APP %s: cleanup acknowledged by %s", job_id, peer_id)
            if pending['remaining']:
                self.logger.info("APP %s: waiting for deletion acknowledgements from %s", job_id, sorted(pending['remaining']))
                return
            del self.pending_deletions[job_id]
            pending['timer'].cancel()
            if pending['errors']:
                self.job_states.setdefault(job_id, {})['state'] = 'DeleteFailed'
                self.logger.error("APP %s: state=DeleteFailed; %s", job_id, '; '.join(pending['errors']))
            else:
                self._clear_job_data(job_id)
                self.logger.info("APP %s: deletion completed successfully on all notified RAs", job_id)
            pending['complete'](job_id, pending['errors'])

    def _handle_job_status_query(self, peer_id: str, message: Dict[str, Any]):
        """Handle job status query requests"""
        self.logger.info("Application status query received from %s", peer_id)
        job_id = message.get('job_id', 'unknown')
        response = {
            "job_id": job_id,
            "ra_id": self.ra_id,
            "state": self.job_states.get(job_id, {}).get("state", "unknown"),
            "resources_available": True,
            "queue_length": 0
        }
        self.peer.send(peer_id, "MSG_STATE_INFO", response)
        self.logger.info("[APP=%s] Application status sent to %s", job_id, peer_id)

    # Ze-TODO: verify the implementation
    def _handle_job_status_query_all(self, peer_id: str, message: Dict[str, Any]):
        """Handle all job status query requests."""

        self.logger.info("All-application status query received from %s", peer_id)

        # 1) List all job IDs from self.job_states
        job_ids = list(self.job_states.keys())

        if not job_ids:
            response = {
                "job_id": "none",
                "ra_id": self.ra_id,
                "state": "no_jobs",
                "resources_available": True,
                "queue_length": 0,
                "last_job": True,
            }
            self.peer.send(peer_id, "MSG_STATE_INFO", response)
            self.logger.info("No applications found; empty status response sent to %s", peer_id)
            return

        # # 2) Send status of each job back
        # for job_id in job_ids:
        #     job_state = self.job_states.get(job_id, {})

        #     response = {
        #         "job_id": job_id,
        #         "ra_id": self.ra_id,
        #         "state": job_state.get("state", "unknown"),
        #         "resources_available": True,
        #         "queue_length": 0,
        #     }

        #     self.peer.send(peer_id, "MSG_STATE_INFO", response)
        #     self.logger.info(f"Sent job status for {job_id} to {peer_id}")

        # 2) Send status of each job back
        for i, job_id in enumerate(job_ids):
            job_state = self.job_states.get(job_id, {})

            response = {
                "job_id": job_id,
                "ra_id": self.ra_id,
                "state": job_state.get("state", "unknown"),
                "resources_available": True,
                "queue_length": 0,
                "last_job": i == len(job_ids) - 1,
            }

            self.peer.send(peer_id, "MSG_STATE_INFO", response)
            self.logger.info(
                f"Sent application status for {job_id} to {peer_id} "
                f"(last_job={response['last_job']})"
            )

        self.logger.info("Application statuses sent to %s: count=%s", peer_id, len(job_ids))
        

    def _handle_resource_query(self, peer_id: str, message: Dict[str, Any]):
        """Handle resource availability queries"""
        self.logger.info(f"Received resource query from {peer_id}")
        response = {
            "ra_id": self.ra_id,
            "capacity": self.capacity.get('capacity', {}),
            "pricing": self.capacity.get('pricing', {}),
            "locality": self.capacity.get('locality', {}),
            "available": True
        }
        self.peer.send(peer_id, "MSG_RESOURCE_INFO", response)

    def _handle_heartbeat(self, peer_id: str, message: Dict[str, Any]):
        """Handle heartbeat messages"""
        response = {
            "ra_id": self.ra_id,
            "status": "alive",
            "timestamp": message.get('timestamp')
        }
        self.peer.send(peer_id, "MSG_HEARTBEAT_ACK", response)

    @staticmethod
    def _new_application_id(now=None):
        """Create an RA-independent, provider-safe application identifier."""
        now = now or datetime.now()
        return "app-" + now.strftime("%Y%m%d-%H%M%S-%f")[:-3]

    def _handle_job_submit(self, peer_id: str, message: Dict[str, Any]):
        """Handle application submission from client - Hub RA only"""
        self.logger.info("[STAGE=OFFERS RA=%s] Application submission received from %s",
                         self.ra_id, peer_id)

        client_id = message.get('client_id')
        # Keep the protocol field name job_id for compatibility, while application
        # and cluster identities no longer depend on the receiving RA.
        job_id = self._new_application_id()
        self.logger.info("[STAGE=OFFERS RA=%s APP=%s] Application ID created",
                         self.ra_id, job_id)

        self.job_states[job_id] = {}
        self._update_job_state(job_id, "Pending")
        self.job_clients[job_id] = message.get('client_id')


        ask_yaml = message.get('tosca')
        # initialise application tosca
        self.job_tosca[job_id] = ask_yaml

        # Ze-done: Using TOSCA library to validate and parse the tosca then extract resource requirements
        try:
            if self.bootstrap_peers:
                raise ValueError("APP submissions must be sent to a hub RA")
            #validate_microservice_names(ask_yaml)
            write_yaml(ask_yaml, 'tosca.yaml')
            # 1) (done) validate and parse
            self.tosca[job_id] = Sardou('tosca.yaml') #(to validate, may fail if invalid)
            self.logger.info("[STAGE=OFFERS RA=%s APP=%s] SAT validated",
                             self.ra_id, job_id)
            
            
            save_path = f"./KB/tosca_{job_id}.yaml"
            # KB-DONE: save the tosca file to local first, then upload to KB, in the future, we can directly upload the tosca content to KB without saving a local file
            with open(save_path, 'w') as f:
                yaml.dump(self.job_tosca[job_id], f)

            self.logger.debug("[STAGE=OFFERS RA=%s APP=%s] SAT saved at %s",
                              self.ra_id, job_id, save_path)
            upload = KBClient.upload_SAT_to_KB(job_id, self.job_tosca[job_id])
            if upload["success"]:
                # Should be a info log
                self.logger.info("[STAGE=OFFERS RA=%s APP=%s] SAT uploaded to OptimusDB: %s",
                                 self.ra_id, job_id, upload['filename'])
            else:
                # Should be an error log
                raise RuntimeError(f"Upload to OptimusDB failed: {upload['error']}")

            download = KBClient.download_SAT_from_KB(job_id)
            if download["success"]:
                # Should be an info log
                self.logger.debug("[STAGE=OFFERS RA=%s APP=%s] SAT downloaded from OptimusDB: %s; content=%s",
                                  self.ra_id, job_id, download['filename'], download['data'])
            else:
                # Should be an error log
                raise RuntimeError(f"Download from OptimusDB failed: {download['error']}")


            ask_yaml = self.tosca[job_id].get_requirements()
            self._log_sat_requirements(job_id, ask_yaml)
            self._update_job_state(job_id, "Initialising")
            client_id = message.get('client_id')
            all_ras = self.peer.find_peers({"peer_type": "RA"})
            if not ask_yaml:
                raise ValueError("No resource requirements in application submission")
                

            # Hub RA processes resource requirements and broadcasts to other RAs
            if not self.bootstrap_peers:
                self.logger.info("[STAGE=OFFERS RA=%s APP=%s] Broadcasting requirements to RAs",
                                 self.ra_id, job_id)

                # Find all other RAs in network
                all_ras = self.peer.find_peers({"peer_type": "RA"})
                other_ras = [ra for ra in all_ras if ra != self.ra_id]

                broadcast_message = {
                    "job_id": job_id,
                    "client_id": client_id,
                    # cap-lib-done: replace requirements with tosca
                    # KB-done: maybe not required as one could download the tosca from KB.
                    #"ask_yaml" : self.job_tosca[job_id], #"tosca.yaml", #/ rm ask_yaml = self.tosca[job_id].get_requirements()
                    #"ask_yaml": ask_yaml,
                    "timestamp": message.get('timestamp'),
                    "hub_ra": self.peer.peer_id,
                    "private_ranking": private_ranking_context,
                    #"hub_ra": self.ra_id
                }

                # Broadcast to all other RAs
                for ra_id in other_ras:
                    self.peer.send(ra_id, "MSG_JOB_BROADCAST", broadcast_message)
                    self.logger.debug("[STAGE=OFFERS RA=%s APP=%s] Requirements sent to RA=%s",
                                      self.ra_id, job_id, ra_id)

                # Process locally as well
                self._process_job_requirements(
                    job_id, client_id, save_path, self.peer.peer_id,
                    private_ranking_context,
                )
            else:
                self.logger.warning("[STAGE=OFFERS RA=%s APP=%s] Non-hub RA received direct application submission",
                                    self.ra_id, job_id)
        except Exception as e:
            self.logger.exception("[STAGE=OFFERS RA=%s APP=%s] Failed to process SAT",
                                  self.ra_id, job_id)
            self._update_job_state(job_id, new_state="Invalid")
            self.peer.send(peer_id, "MSG_SUBMIT_RESPONSE", {
                "ra_id": self.ra_id,
                "result": "failure",
                "message": str(e),
            })
            return None
  

    def _start_job_deletion(self, job_id, message, complete):
        """Track acknowledgements before reporting deletion to the requester."""
        if job_id in self.pending_deletions:
            complete(job_id, ["Application deletion is already in progress"])
            return
        if not job_id or not any(job_id in data for data in (
                self.job_states, self.job_offers, self.job_tosca,
                self.job_capreg_allocated, self.lead_resource)):
            complete(job_id, ["Application not found"])
            return
        selected_ms = self.lead_resource.get(job_id)
        offers = self.job_offers.get(job_id, {}).get(selected_ms, {})
        lead_offer = self._first_offer_instance(next(iter(offers.values()), {}))
        lead_ra = (lead_offer or {}).get('ids', {}).get('ra_id')
        if selected_ms is not None and not lead_ra:
            complete(job_id, ["Cannot determine the lead RA for cluster deletion"])
            return
        targets = set(self.peer.find_peers({"peer_type": "RA"}))
        targets.update(self.job_responses.get(job_id, {}))
        for offers in self.job_offers.get(job_id, {}).values():
            for offer in offers.values():
                for instance in self._offer_instances(offer):
                    ra_id = instance.get('ids', {}).get('ra_id')
                    if ra_id:
                        targets.add(ra_id)
        if lead_ra:
            targets.add(lead_ra)
        targets.discard(self.ra_id)
        targets.add(self.peer.peer_id)
        self.pending_deletions[job_id] = {
            'remaining': set(targets), 'errors': [], 'complete': complete,
        }
        pending = self.pending_deletions[job_id]
        def expire():
            with self.deletion_lock:
                if self.pending_deletions.get(job_id) is not pending:
                    return
                self.logger.error("APP %s: deletion timed out waiting for %s", job_id, sorted(pending['remaining']))
                for target in list(pending['remaining']):
                    self._handle_delete_job_ack(target, {
                        'job_id': job_id, 'result': 'failure',
                        'message': 'Timed out waiting for deletion acknowledgement',
                    })
        timer = threading.Timer(self.config.get('deletion_timeout_seconds', 120), expire)
        timer.daemon = True
        pending['timer'] = timer
        timer.start()
        self.job_states.setdefault(job_id, {})['state'] = 'Deleting'
        self.logger.info("APP %s: state=Deleting; lead RA=%s; notifying RAs %s", job_id, lead_ra, sorted(targets))
        payload = {
            'job_id': job_id, 'LR_id': lead_ra,
            'hub_ra': self.peer.peer_id, 'timestamp': message.get('timestamp'),
        }
        for target in targets - {self.peer.peer_id}:
            try:
                self.peer.send(target, "MSG_DELETE_JOB_BROADCAST", payload)
                self.logger.info("APP %s: deletion broadcast sent to %s", job_id, target)
            except Exception as exc:
                self._handle_delete_job_ack(target, {
                    'job_id': job_id, 'result': 'failure', 'message': str(exc),
                })
        self._handle_delete_job_broadcast(self.peer.peer_id, payload)

    def _handle_job_delete(self, peer_id: str, message: Dict[str, Any]):
        self.logger.info("[STAGE=DELETION RA=%s APP=%s] Application deletion requested by %s",
                         self.ra_id, message.get('job_id'), peer_id)
        def complete(job_id, errors):
            log = self.logger.error if errors else self.logger.info
            log("APP %s: deletion result for requester %s: %s", job_id, peer_id, '; '.join(errors) if errors else 'success')
            self.peer.send(peer_id, "MSG_DELETE_RESPONSE", {
                'job_id': job_id, 'ra_id': self.ra_id,
                'result': 'failure' if errors else 'success',
                'message': '; '.join(errors) if errors else 'Application deleted successfully',
            })
        self._start_job_deletion(message.get('job_id'), message, complete)

    def _handle_job_delete_all(self, peer_id: str, message: Dict[str, Any]):
        job_ids = set(self.job_states) | set(self.job_offers) | set(self.lead_resource)
        self.logger.info("[STAGE=DELETION RA=%s] Delete-all request from %s; applications=%s",
                         self.ra_id, peer_id, len(job_ids))
        remaining = set(job_ids)
        def complete(job_id, errors):
            remaining.discard(job_id)
            log = self.logger.error if errors else self.logger.info
            log("Delete-all for %s: APP=%s; result=%s; remaining=%s", peer_id, job_id, '; '.join(errors) if errors else 'success', len(remaining))
            self.peer.send(peer_id, "MSG_DELETE_ALL_RESPONSE", {
                'job_id': job_id, 'ra_id': self.ra_id,
                'result': 'failure' if errors else 'success',
                'message': '; '.join(errors) if errors else 'Application deletion completed',
                'last_job': not remaining,
            })
        if not job_ids:
            complete(None, [])
        for job_id in sorted(job_ids):
            self._start_job_deletion(job_id, message, complete)

    def _handle_job_broadcast(self, peer_id: str, message: Dict[str, Any]):
        """Handle job broadcast from hub RA"""
        self.logger.info(f"Received application resource requirement broadcast from hub {peer_id}")

        job_id = message.get('job_id')
        if job_id in self.deleted_jobs or job_id in self.pending_deletions:
            return
        client_id = message.get('client_id')
    
        ask_yaml = KBClient.download_SAT_from_KB(job_id)
        if ask_yaml:
            # Should be an info log
            self.logger.info(f"RA{self.ra_id}: {ask_yaml['filename']} downloaded successfully from OptimusDB")
            #print(f"RA{self.ra_id}: {ask_yaml['filename']} downloaded successfuly from KB")
            self.logger.debug("[STAGE=OFFERS RA=%s APP=%s] Downloaded SAT: %s",
                              self.ra_id, job_id, ask_yaml["data"])
        else:
            # Should be an error log
            self.logger.error(f"RA{self.ra_id}: Download from OptimusDB failed: {ask_yaml['error']}")

        hub_ra = message.get('hub_ra')
        private_ranking_context = message.get('private_ranking')
        if not private_ranking_context:
            raise ValueError("Job broadcast is missing private-ranking context")
        self.private_ranking_public[job_id] = private_ranking_context
        all_ras = self.peer.find_peers({"peer_type": "RA"})

        save_path = f"./KB/tosca_{job_id}.yaml"
        with open(save_path, 'w') as f:
            yaml.safe_dump(ask_yaml["data"], f)
        self.logger.debug("[STAGE=OFFERS RA=%s APP=%s] SAT saved at %s",
                          self.ra_id, job_id, save_path)
        
        # Process job requirements
        self._process_job_requirements(
            job_id, client_id, save_path, hub_ra, private_ranking_context
        )

    # cap-lib-DONE: replace this _process_job_requirements func to support cap-lib
    def _process_job_requirements(self, job_id: str, client_id: str, ask_yaml: str, hub_ra: str):
        self.logger.info("[STAGE=OFFERS RA=%s APP=%s] Evaluating SAT resource requirements",
                         self.ra_id, job_id)

        if not self.capacity:
            self.logger.warning("No capacity data available for evaluation")
            return

        # Sardou and the capacity registry both understand host.count. Keep the
        # original SAT intact so the registry can reserve a complete count-aware
        # offer atomically.
        offers = self.capreg.resource_offer_generate_from_SAT_file(job_id, ask_yaml)
        self.logger.info("[STAGE=OFFERS RA=%s APP=%s] Complete offers returned by lib_cap:\n%s",
                         self.ra_id, job_id, yaml.dump(offers))
        self.logger.info("[STAGE=OFFERS RA=%s APP=%s] Offer generation completed: requirements=%s",
                         self.ra_id, job_id, len(offers))
        self._maybe_dump_capacity("offers reserved", job_id)
    # Ze-comment: by far each RA returns its offer
    # offers should be sent to the main RA now!
       # Send consolidated response to client
        response_message = {
           "job_id": job_id,
           "ra_id": self.ra_id,
           "cap_id": self.ra_cap_id,
           "provider": self.capacity.get('metadata', {}).get('resource-provider'),
           "timestamp": time.time(),
           "responses": protected_offers
        }

        all_ras = self.peer.find_peers({"peer_type": "RA"})
        self.peer.send(hub_ra, "MSG_RESOURCE_RESPONSE", response_message)
    


    
    def _handle_resource_response(self, peer_id, message):
        """
            Ze:
            Process resource response from RA
            The Hub RA receives RESOURCE_RESPONSE msgs from all RAs.
            It compiles the responses, finds valid combinations, ranks them using AI algorithm, and selects one.
            The lead resource (LR) is then created based on the selected offer.
            Only LR is created here because it will create the k3s cluster and returns the master info to the hub RA so that other RAs can connect to it.
        """

        job_id = message.get('job_id')
        if job_id in self.deleted_jobs or job_id in self.pending_deletions:
            return
        ra_id = message.get('ra_id')
        self.logger.info("[STAGE=OFFERS RA=%s APP=%s] Resource response received from RA=%s",
                         self.ra_id, job_id, ra_id)
        provider = message.get('provider')
        responses = message.get('responses', {})
        len_res = len(responses)
        #print(f"len of job responses for job {job_id} is {len_res}")
        
        if job_id not in self.job_responses:
            self.job_responses[job_id] = {}

        self.job_responses[job_id][ra_id] = {
            'provider': provider,
            'cap_id': message.get('cap_id'),
            'responses': responses
        }
        sat = self.tosca.get(job_id)
        requirements = sat.get_requirements() if sat else {}
        self._log_resource_responses(job_id, ra_id, responses, requirements)

        # Check if all RAs have responded
        all_ras = self.peer.find_peers({"peer_type": "RA"})
        self.logger.debug("[STAGE=OFFERS RA=%s APP=%s] Responses=%s expected=%s",
                          self.ra_id, job_id,
                          len(self.job_responses.get(job_id, {})), len(all_ras) + 1)
        #here we need len(all_ras) + 1 because all_ras does not include the main ra, the main ra cannot be detected with the function self.peer.find_peers({"peer_type": "RA"}).
        if len(self.job_responses.get(job_id, {})) >= len(all_ras)+1:
            self.logger.info("[STAGE=OFFERS RA=%s APP=%s] Received offers from all RAs; compiling",
                             self.ra_id, job_id)
            # cap-lib-Done: this function compiles all combinations based on individual response
            # a successful outcome of this function is the selected job offer, self.job_offers[job_id]
            self._compile_and_display_results(job_id)
        else:
            return
        # Amjad: appeared also if there are offers. temporary commenting
        #test
        # ADDED: Check if job_offers[job_id] is None (no valid combinations)
        if not self.job_offers.get(job_id):
            # Every RA reserved candidate offers while evaluating this job.
            for ra_id in self.peer.find_peers({"peer_type": "RA"}) + [self.ra_id]:
                self.peer.send(ra_id, "MSG_SELECTED_OFFER", {
                    "job_id": job_id, "offer_info": {}
                })
            self.logger.error(
                    "No valid resource combinations for application %s",
                    job_id,
                )
            client_id = self.job_clients.get(job_id)
            if client_id:
                self.logger.debug("[STAGE=OFFERS RA=%s APP=%s] Sending failure response to client=%s",
                                  self.ra_id, job_id, client_id)
                submit_response_message = {
                        "ra_id": self.ra_id,
                        "result": "failure",
                        "message": "Failed to compile resource offers"
                        }
                self.peer.send(client_id, "MSG_SUBMIT_RESPONSE", submit_response_message)
            self._update_job_state(job_id, "Failed")
            return None
        else:
            client_id = self.job_clients.get(job_id)
            self.logger.debug("[STAGE=OFFERS RA=%s APP=%s] Submission accepted; client=%s",
                              self.ra_id, job_id, client_id)
            if client_id:
                self.logger.debug("[STAGE=OFFERS RA=%s APP=%s] Sending acceptance response to client=%s",
                                  self.ra_id, job_id, client_id)
                submit_response_message = {
                        "job_id": job_id,
                        "swarm_id": job_id,
                        "ra_id": self.ra_id,
                        "result": "accepted",
                        "final": False,
                        "message": "Resource offers compiled; waiting for resource creation and SA deployment"
                        }
                self.peer.send(client_id, "MSG_SUBMIT_RESPONSE", submit_response_message)


        

        self.logger.info("[STAGE=DEPLOYMENT RA=%s APP=%s] Selecting lead node",
                         self.ra_id, job_id)
        # Ze-DONE: randomly select a resource's RA node as LR
        # Ze-DONE: for demo purpose, we hardcode the lead resource to be 'ra-aws-cloud-us'
        #self.lead_resource[job_id] = next((k for k, v in self.job_offers[job_id].items() if v.get('ra_id') == 'ra-aws-cloud-us'), None)
        
        import random
        # 1. Look inside the nested offer to see if it has an ra_id
        valid = []
        demonsrator_ra = None
        for ms_id, offers in self.job_offers[job_id].items():
            # Get the first offer_id in this service
            for offer_id, data in offers.items():
                if data.get("ids", {}).get("ra_id"):
                    valid.append(ms_id)
                    demonsrator_ra = data.get("ids", {}).get("ra_id")
                    break # Move to next microservice

        # 2. Pick a Lead Resource

        if demonsrator_ra == "UST-RA" and "micro-processing" in valid:
            self.lead_resource[job_id] = "micro-processing"
        else:
            self.lead_resource[job_id] = random.choice(valid) if valid else None
        # 1. Look inside the nested offers to find the specific RA ID
        # This correctly handles: job_offers[job_id][ms_id][offer_id]['ids']['ra_id']
        #self.lead_resource[job_id] = next(
        #    (ms_id for ms_id, offers in self.job_offers[job_id].items()
        #    #if any(data.get('ids', {}).get('ra_id') == 'ra-aws-cloud-us' for data in offers.values())),
        #    #if any(data.get('ids', {}).get('ra_id') == 'ra-aws-edge-uk' for data in offers.values())),
        #    if any(data.get('ids', {}).get('ra_id') == 'ra-sztaki-cloud-hu' for data in offers.values())),
        #    None
        #)


        #print(f"[DEBUG] lead_resource for job {job_id} is {self.lead_resource[job_id]}")
        # 3. Safely extract the details from the chosen Lead Resource
        selected_ms = self.lead_resource[job_id]
        self.logger.debug("[STAGE=DEPLOYMENT RA=%s APP=%s] Selected lead node=%s",
                          self.ra_id, job_id, selected_ms)
        if selected_ms:
            # Get the keys and ensure there is at least one offer
            offer_keys = list(self.job_offers[job_id][selected_ms].keys())
            if not offer_keys:
                self.logger.error(f"Microservice {selected_ms} has no offers!")
                return
               
            offer_id = offer_keys[0]
            offer_data = self.job_offers[job_id][selected_ms][offer_id]
            
            # Using .get() for production safety
            ids = offer_data.get("ids", {})
            LR_id = ids.get("ra_id")
            provider = ids.get("provider_id")
            instance_type = ids.get("res_id")
            
            self.logger.info("[STAGE=DEPLOYMENT RA=%s APP=%s NODE=%s] Lead node assigned to RA=%s",
                             self.ra_id, job_id, selected_ms, LR_id)
        else:
            self.logger.error("No valid lead resource found!")
            return

        # # Ze-DONE: New approach to select the best offer based on resource capacity
        # valid = []
        # for ms_id, offers in self.job_offers[job_id].items():
        #     for offer_id, data in offers.items():
        #         ids = data.get("ids", {})

        #         ra_id = ids.get("ra_id")
        #         res_id = ids.get("res_id")

        #         if not ra_id or not res_id:
        #             continue

        #         capacity = self._get_resource_capacity(res_id)

        #         if capacity is None:
        #             print(f"[WARN] Resource type {res_id} not found in capacity-config.yaml")
        #             continue

        #         valid.append({
        #             "ms_id": ms_id,
        #             "offer_id": offer_id,
        #             "ra_id": ra_id,
        #             "res_id": res_id,
        #             "provider_id": ids.get("provider_id"),
        #             "capacity": capacity,
        #         })

        # best = max(valid, key=lambda x: x["capacity"]) if valid else None

        # if best:
        #     self.lead_resource[job_id] = best["ms_id"]

        #     selected_ms = best["ms_id"]
        #     offer_id = best["offer_id"]
        #     offer_data = self.job_offers[job_id][selected_ms][offer_id]

        #     LR_id = best["ra_id"]
        #     provider = best["provider_id"]
        #     instance_type = best["res_id"]

        #     print(f"[DEBUG] selected ms is {selected_ms}")
        #     print(f"[DEBUG] selected offer is {offer_id}")
        #     print(f"[DEBUG] selected res_id is {instance_type}")
        #     print(f"[DEBUG] selected capacity is {best['capacity']}")
        # else:
        #     self.lead_resource[job_id] = None
        #     print(f"[ERROR] No valid lead resource found for job {job_id}")
        #     return



        # cap-lib-DONE: Now, we should have selected an offer, it would be good to let individual RA know so that they can update capacity status
        # how to let them know? either sending a complete offer back with msg: update_capacity_status/the_selected_offer or send individual RA specific resource
        msg_selected_offer = {
                "job_id": job_id,
                "hub_ra": self.peer.peer_id,
                "timestamp": message.get('timestamp'),
                "offer_info": self.job_offers[job_id]
        }
            
        all_ras = self.peer.find_peers({"peer_type": "RA"})
        all_ras += [self.ra_id] # add the main RA to the list of RAs to be informed, because the main RA also needs to update its capacity status based on the selected offer
        self.logger.debug("[STAGE=OFFERS RA=%s APP=%s] Notifying RAs of selection: %s",
                          self.ra_id, job_id, all_ras)
        for ra_id in all_ras:
            #print(f"Sending selected offer to RA {ra_id} from RA {self.ra_id}")
            self.peer.send(ra_id, "MSG_SELECTED_OFFER", msg_selected_offer)
            #print(f"Sent selected offer to RA {ra_id} from RA {self.ra_id}")
              

        if _os.getenv("AUTO_APPROVE", "false") == "true":
            self.logger.debug("[STAGE=DEPLOYMENT RA=%s APP=%s] AUTO_APPROVE enabled",
                              self.ra_id, job_id)
            time.sleep(2)  # Simulate a brief pause for realism
        else:
            key_to_continue = input("Press a key to continue: ")
        msg_lead_resource_request_ra = {
                "job_id": job_id,
                "hub_ra": self.peer.peer_id,
                "lead_resource": True,
                "leader_resource_name": self.lead_resource[job_id],
                "timestamp": message.get('timestamp'),
                "instance": {"cloud": provider, "k3s_role": "master",
                             "node-name": selected_ms,
                             "original-ms-id": offer_data["ids"]["ms_id"],
                             "offer-id": offer_id},
                "tosca": self.job_tosca[job_id],
                "offer_info": self.job_offers[job_id]
        }
        
        self._track_master_creation(job_id, LR_id)
        try:
            self._send_deployment_message(LR_id, "MSG_CREATE_LEAD_RESOURCE", msg_lead_resource_request_ra)
        except Exception as exc:
            with self.deployment_lock:
                self._fail_deployment(job_id, f'Cannot request master creation: {exc}')
            return
        self.logger.info("[STAGE=DEPLOYMENT RA=%s APP=%s NODE=%s] Lead-node request sent to RA=%s",
                         self.ra_id, job_id, selected_ms, LR_id)
        self.logger.debug("[STAGE=DEPLOYMENT RA=%s APP=%s] Selected node entries: %s",
                          self.ra_id, job_id, len(self.job_offers[job_id]))

    
    # cap-lib-DONE: this function should be modified to create all combination
    def _compile_and_display_results(self, job_id):
        """
        Collect all resource responses, compile and display all combinations
        """
        self.logger.info("[STAGE=OFFERS RA=%s APP=%s] Compiling resource offers",
                         self.ra_id, job_id)

        ra_responses = self.job_responses.get(job_id, {})

        # Extract all resource names from responses
        all_resource_names = set()
        for ra_id, ra_data in ra_responses.items():
            if ra_data['responses']:
                all_resource_names.update(ra_data['responses'].keys())

        if not all_resource_names:
            self.logger.error("[STAGE=OFFERS RA=%s APP=%s] No resource requirements found",
                              self.ra_id, job_id)
            return

        # Display response matrix
        
        requirements = self.tosca[job_id].get_requirements()
        resource_names = sorted(requirements)
        # Build one bordered matrix so the cross-RA result remains easy to scan.
        first_column_width = max(
            30,
            len("RA (Provider)"),
            *(len(f"{ra_id} ({data.get('provider')})")
              if data.get('provider') else len(str(ra_id))
              for ra_id, data in ra_responses.items()),
        )
        resource_widths = {
            name: max(15, len(name.title())) for name in resource_names
        }
        header_cells = [f"{'RA (Provider)':<{first_column_width}}"]
        header_cells.extend(
            f"{name.title():<{resource_widths[name]}}" for name in resource_names)
        matrix_rows = [" | ".join(header_cells).rstrip()]

        for ra_id, ra_data in ra_responses.items():
            provider = ra_data['provider']
            responses = ra_data['responses']
            row_cells = []
            ra_provider = f"{ra_id} ({provider})" if provider else str(ra_id)
            row_cells.append(f"{ra_provider:<{first_column_width}}")

            for resource_name in resource_names:
                answer = "No"
                if resource_name in responses:
                    resource_data = responses[resource_name]

                    # ignore colocated-only entries
                    if not ("colocated" in resource_data and len(resource_data) == 1):
                        if any(self._offer_instances(v) for v in resource_data.values()):
                            answer = "Yes"

                row_cells.append(f"{answer:<{resource_widths[resource_name]}}")
            matrix_rows.append(" | ".join(row_cells).rstrip())

        matrix_title = f"RESOURCE OFFER RESPONSE SUMMARY — APP {job_id}"
        separator = "=" * max(140, len(matrix_title),
                                *(len(row) for row in matrix_rows))
        matrix = "\n".join([
            separator,
            matrix_title,
            separator,
            matrix_rows[0],
            "-" * len(matrix_rows[0]),
            *matrix_rows[1:],
            separator,
        ])
        self.logger.info("\n%s", matrix)

        self.logger.info("[STAGE=OFFERS RA=%s APP=%s] Finding valid offer combinations",
                         self.ra_id, job_id)
        #print(f"[DEBUG] resource_names: {resource_names}")
        # Find feasible resource combinations
        ra_responses = self._transform_ra_responses(ra_responses) # transform the ra_responses to make it easier to find combinations
        
        with open("ra_responses.json", "w") as f:
            json.dump(ra_responses, f, indent=2)

        valid_combinations = self._find_valid_combinations(ra_responses, resource_names)

        with open("valid_combinations__.json", "w") as f:
            json.dump(valid_combinations, f, indent=2)
        
        #filename = "valid_combinations.json"
        #with open(filename, "r") as f:
        #    valid_combinations = json.load(f)

        # print(f"[DEBUG] Testing valid combinations loaded from file: {filename}")
        
        trust_scores = self._get_trust_scores_for_offers(job_id, valid_combinations)
        self.logger.debug("[STAGE=RANKING RA=%s APP=%s] Trust scores: %s",
                          self.ra_id, job_id, trust_scores)
        if valid_combinations:
            self.logger.info("[STAGE=OFFERS RA=%s APP=%s] Valid combined offers: %s",
                             self.ra_id, job_id, len(valid_combinations))
            
            # Use .values() to get the dictionary data, not just the "combination_1" string
            for i, combination in enumerate(valid_combinations.values(), 1):
                resource_items = []
                # combination.keys() are now "details_v1", "ratings_v1", etc.
                for ms_id in sorted(combination.keys()):
                    # This is the inner dict (e.g., the "ra-fuelics..." key)
                    offers = combination[ms_id]
                    
                    for offer_id, data in offers.items():
                        ids = data['ids']
                        ra_id = ids.get('ra_id', 'unknown')
                        resource_items.append(f"{ms_id}: {ra_id}")

                combo_str = f"{i}. " + ", ".join(resource_items)
                self.logger.debug("[STAGE=RANKING RA=%s APP=%s] %s; energy=%.2f bandwidth=%s price=%.2f reliability=%.2f",
                                  self.ra_id, job_id, combo_str, energy_consumption,
                                  total_bandwidth, total_price, total_reliability)
            
            # Randomly select one combination
            # Ze：we will use AI algorithm to select the best combination instead of random selection
            #selected_index = random.randint(0, len(valid_combinations) - 1)
            
            # Using AI algorithm to select the best combination
            selected_index = self._rank_resource_offers(
                valid_combinations, job_id, trust_scores)
            ranked_indices = self._offer_rankings.get(job_id, [selected_index])
            self._log_ranked_combinations(
                job_id, valid_combinations, ranked_indices, trust_scores)
            # Convert the NumPy index to a standard Python list of keys
            combination_keys = list(valid_combinations.keys())

            # Ensure the index is a standard Python int, then get the key name
            selected_key = combination_keys[int(selected_index)]
            selected_combination = valid_combinations[selected_key]
            #selected_combination = valid_combinations[selected_index]
            
            self.logger.info("[STAGE=RANKING RA=%s APP=%s] Selected combined offer #%s",
                             self.ra_id, job_id, selected_index + 1)
            
            resource_items = []
            for ms_id in sorted(selected_combination.keys()):
                offers = selected_combination[ms_id]
            
                # The JSON has an offer_id key (like 'ra-fuelics...') before the data
                for offer_id, data in offers.items():
                    ids = data.get('ids', {})
                    ra_id = ids.get('ra_id', 'unknown')
                    resource_items.append(f"{ms_id}: {ra_id}")

            
            self.logger.info("[STAGE=RANKING RA=%s APP=%s] Selected nodes=%s energy=%.2f bandwidth=%s price=%.2f reliability=%.2f",
                             self.ra_id, job_id, ", ".join(resource_items),
                             energy_consumption, total_bandwidth, total_price,
                             total_reliability)
        else:
            self.logger.error("[STAGE=OFFERS RA=%s APP=%s] No valid combined offers",
                              self.ra_id, job_id)
            selected_combination = None
            return
        # Save valid_combinations to a JSON file
        with open("valid_combinations.json", "w") as f:
            json.dump(valid_combinations, f, indent=2)
        # Complete job processing
        time.sleep(1)
        self.job_complete = True
        if job_id not in self.job_offers:
            self.job_offers[job_id] = {}

        self.job_offers[job_id] = selected_combination
        self.logger.debug("[STAGE=RANKING RA=%s APP=%s] Selected offer payload: %s",
                          self.ra_id, job_id, self.job_offers[job_id])
        #self.peer.leave().addCallback(lambda _: self.peer.stop())


    def _transform_ra_responses(self,input_data):
        transformed = {}

        for original_ra_key, content in input_data.items():
            responses = content.get('responses', {})
            
            # Determine the target RA key from the actual data if possible
            # We look for the first microservice that has real offers
            target_ra_id = None
            for ms_id, offers in responses.items():
                if "colocated" not in offers:
                    first_offer = self._first_offer_instance(next(iter(offers.values())))
                    if not first_offer:
                        continue
                    target_ra_id = first_offer.get('ids', {}).get('ra_id')
                    break
            
            # Fallback to the original key if no offers are found
            final_key = target_ra_id if target_ra_id else original_ra_key
            
            # Assign the stripped-down response directly
            transformed[final_key] = responses

        return transformed

    @staticmethod
    def _offer_instances(offer):
        """Return the concrete instances in a capacity offer."""
        if isinstance(offer, dict) and 'ids' in offer:
            return [offer]
        if isinstance(offer, list):
            return [item for item in offer if isinstance(item, dict) and 'ids' in item]
        return []

    def _log_sat_requirements(self, job_id, requirements):
        """Display each microservice's requested resources and host count."""
        requirements = requirements or {}
        if not requirements:
            return
        rows = []
        constraint_columns = ["CPU", "Memory", "Device Type", "Location"]
        for ms_id, requirement in sorted((requirements or {}).items()):
            requirement = requirement if isinstance(requirement, dict) else {}
            expression = str(requirement.get('expression', 'unspecified')).strip()
            if expression.startswith('lambda vals:'):
                expression = expression[len('lambda vals:'):].strip()
            count = requirement.get('count', 1)
            colocated = requirement.get('colocated') or []
            colocated_text = ", ".join(map(str, colocated)) if colocated else "-"
            constraints = self._parse_requirement_constraints(expression)
            for column in constraints:
                if column not in constraint_columns:
                    constraint_columns.append(column)
            rows.append({
                "Microservice": str(ms_id),
                **constraints,
                "Count": str(count),
                "Colocated With": colocated_text,
            })
            self.logger.debug(
                "[STAGE=OFFERS RA=%s APP=%s MS=%s] Full SAT requirement: %s",
                self.ra_id, job_id, ms_id, requirement)

        headings = ["Microservice", *constraint_columns, "Count", "Colocated With"]
        row_values = [tuple(row.get(heading, "-") for heading in headings) for row in rows]
        widths = [
            max(len(headings[index]), *(len(row[index]) for row in row_values))
            for index in range(len(headings))
        ]

        def format_row(values):
            return " | ".join(
                f"{value:<{widths[index]}}" for index, value in enumerate(values)
            ).rstrip()

        header = format_row(headings)
        matrix_rows = [format_row(row) for row in row_values]
        title = f"SAT RESOURCE REQUIREMENTS — APP {job_id}"
        separator = "=" * max(140, len(title), len(header),
                                *(len(row) for row in matrix_rows))
        matrix = "\n".join([
            separator,
            title,
            separator,
            header,
            "-" * len(header),
            *matrix_rows,
            separator,
        ])
        self.logger.info("\n%s", matrix)

    @staticmethod
    def _parse_requirement_constraints(expression):
        """Convert Sardou comparison expressions into readable matrix cells."""
        labels = {
            'host.num-cpus': 'CPU',
            'host.cpu': 'CPU',
            'host.cpus': 'CPU',
            'host.mem-size': 'Memory',
            'host.memory': 'Memory',
            'resource.type': 'Device Type',
            'resource.location': 'Location',
            'host.location': 'Location',
            'resource.locality': 'Location',
            'host.locality': 'Location',
            'resource.region': 'Location',
            'host.region': 'Location',
        }
        pattern = re.compile(
            r"vals\[\s*(['\"])(?P<key>.+?)\1\s*\]\s*"
            r"(?P<operator>==|!=|>=|<=|>|<)\s*"
            r"(?P<value>'[^']*'|\"[^\"]*\"|[-+]?\d+(?:\.\d+)?|True|False|None)"
        )
        constraints = {}
        for match in pattern.finditer(expression):
            key = match.group('key')
            label = labels.get(key, key.replace('.', ' ').replace('-', ' ').title())
            operator = match.group('operator')
            value = match.group('value')
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
                value = value[1:-1]
            display = value if operator == '==' else f"{operator} {value}"
            if label in constraints:
                constraints[label] = f"{constraints[label]}, {display}"
            else:
                constraints[label] = display
        return constraints

    def _log_resource_responses(self, job_id, source_ra, responses, requirements=None):
        """State which requested microservices one RA can fulfill."""
        responses = responses or {}
        requirements = requirements or {}
        for ms_id in sorted(set(requirements) | set(responses)):
            offers = responses.get(ms_id, {})
            requirement = requirements.get(ms_id, {})
            requested_count = (requirement.get('count', 1)
                               if isinstance(requirement, dict) else 1)
            if not isinstance(offers, dict):
                self.logger.info(
                    "[STAGE=OFFERS APP=%s] RA=%s cannot fulfill MS=%s: requested_count=%s offers=0",
                    job_id, source_ra, ms_id, requested_count)
                continue
            if offers.get('colocated') and len(offers) == 1:
                self.logger.info(
                    "[STAGE=OFFERS APP=%s] RA=%s fulfills MS=%s through colocation with %s",
                    job_id, source_ra, ms_id, offers['colocated'])
                continue

            instance_counts = []
            resources = set()
            for offer in offers.values():
                instances = self._offer_instances(offer)
                if not instances:
                    continue
                instance_counts.append(len(instances))
                for instance in instances:
                    ids = instance.get('ids', {})
                    resource = (ids.get('res_id') or ids.get('resource_id') or
                                ids.get('provider_id') or ids.get('res_type'))
                    if resource:
                        resources.add(str(resource))
            can_fulfill = any(count >= requested_count for count in instance_counts)
            outcome = "can fulfill" if can_fulfill else "cannot fulfill"
            self.logger.info(
                "[STAGE=OFFERS APP=%s] RA=%s %s MS=%s: requested_count=%s offers=%s offered_counts=%s resources=%s",
                job_id, source_ra, outcome, ms_id, requested_count,
                len(instance_counts), instance_counts, sorted(resources))
            self.logger.debug(
                "[STAGE=OFFERS RA=%s APP=%s MS=%s] Full resource response from RA=%s: %s",
                self.ra_id, job_id, ms_id, source_ra, offers)

    @classmethod
    def _first_offer_instance(cls, offer):
        instances = cls._offer_instances(offer)
        return instances[0] if instances else None

    def _get_trust_scores_for_offers(self, job_id, valid_combinations):
        """Resolve offer RA IDs to CAP IDs and fetch each CAP's trust once."""
        cap_ids_by_ra = {
            ra_id: response.get('cap_id')
            for ra_id, response in self.job_responses.get(job_id, {}).items()
        }
        ra_ids = {
            data.get('ids', {}).get('ra_id')
            for combination in valid_combinations.values()
            for offers in combination.values()
            for data in offers.values()
        }
        scores_by_cap_id = {}
        scores_by_ra = {}
        for ra_id in ra_ids - {None}:
            cap_id = cap_ids_by_ra.get(ra_id)
            if not cap_id:
                self.logger.warning("[STAGE=RANKING APP=%s] No CAP ID for RA=%s; using default trust",
                                    job_id, ra_id)
                scores_by_ra[ra_id] = 1.0
                continue
            if cap_id not in scores_by_cap_id:
                score = self.trust_store.get_trust_score(cap_id, default=1.0)
                scores_by_cap_id[cap_id] = 1.0 if score is None else score
            scores_by_ra[ra_id] = scores_by_cap_id[cap_id]
        return scores_by_ra

    def _rank_resource_offers(self,valid_combinations, job_id, trust_scores=None):
        """Rank resource offers based on QoS attributes using AI algorithm"""
        # Ze-done: Using the TOSCA library to fetch QoS priorities and populate them into the qos_priority template.
        # 1) create a qos_priority template
        # 2) get the qos_priority from the TOSCA
        # 3) populate the qos_priority template

        qos_data = self.tosca[job_id].get_qos()
        self.logger.debug("[STAGE=RANKING RA=%s APP=%s] SAT QoS: %s",
                          self.ra_id, job_id, qos_data)
        qos_priority = get_qos_priorities(qos_data)
        self.logger.debug("[STAGE=RANKING RA=%s APP=%s] QoS priorities: %s",
                          self.ra_id, job_id, qos_priority)
        if not qos_priority:
            self.logger.warning("No QoS priorities found in TOSCA, using default priorities")
            qos_priority = {
                "reliability": 1,
                "latency": 1,
                "energy": 1,
                "bandwidth": 1,
                "price": 1
            }
        reliability_list = []
        latency_list = []
        energy_list = []
        bandwidth_list = []
        price_list = []

        if trust_scores is None:
            trust_scores = self._get_trust_scores_for_offers(job_id, valid_combinations)
        self.logger.debug("[STAGE=RANKING RA=%s APP=%s] Trust scores: %s",
                          self.ra_id, job_id, trust_scores)
        # Ze: for each combination we calculate its qos
        for combination_data in valid_combinations.values():
            total_energy = 0
            total_bandwidth = 0
            total_price = 0
            total_reliability = 0

            # Ze: we sum the total qos consumption of each combination
            for ms_id, offers in combination_data.items():
                for offer_id, resource_data in offers.items():
                    chars = resource_data.get('characteristics', {})
                    
                    total_energy += chars.get('energy.consumption', 0)
                    total_bandwidth += int(chars.get('host.bandwidth', 0))
                    total_price += chars.get('pricing.cost', 0)
                    # Ze-TODO:
                    ra_id = resource_data.get('ids', {}).get('ra_id')
                    if ra_id:
                        trust_score = trust_scores.get(ra_id, 1.0)  # Default to 1.0 if not found
                    else:
                        trust_score = 1.0
                    total_reliability += trust_score

                    # ra_id = resource_data.get('ids', {}).get('ra_id')
                    # total reliability += trust_scores.get(ra_id, 1) # Default to 1 if not found
            # Ze-TODO: seems a problem with ranking, we want low energy, high bandwidth, low price, high reliability, low latency. 
            # So we need to negate the values for energy and price to make them maximization problems.
            energy_list.append(total_energy)
            bandwidth_list.append(total_bandwidth)
            price_list.append(total_price)
            # Ze-TODO: here we assume reliability and latency are not present in RA's CDT
            reliability_list.append(total_reliability)
            self.logger.debug("[STAGE=RANKING RA=%s APP=%s] Combined-offer reliability=%.2f",
                              self.ra_id, job_id, total_reliability)
            latency_list.append(1)


        offer_data = {
            "qos_priority": qos_priority,
            "reliability": reliability_list,
            "energy": energy_list,
            "bandwidth": bandwidth_list,
            "latency": latency_list,
            "price": price_list
        }

        # Save offer data to a JSON file for debugging
        with open("rank-format.json", "w") as f:
            json.dump(offer_data, f, indent=2)

        # Ze: AI ranking algorithm takes qos_priority and qos values of each offer combination as input.
        evaluator = OfferEvaluator(offer_data)
        #optimal_index = evaluator.rank_offers_without_reliability()
        optimal_index = evaluator.rank_offers_with_reliability_addition()
        if not hasattr(self, '_offer_rankings'):
            self._offer_rankings = {}
        self._offer_rankings[job_id] = [int(index) for index in optimal_index]
        # Return first item if optimal_index is not empty
        return optimal_index[0]

    def _log_ranked_combinations(self, job_id, combinations, ranked_indices,
                                 trust_scores, limit=10):
        """Display the highest-ranked compiled offer combinations as a matrix."""
        combination_items = list(combinations.items())
        rows = []
        for rank, index in enumerate(ranked_indices[:limit], 1):
            index = int(index)
            if index < 0 or index >= len(combination_items):
                continue
            combination_name, combination = combination_items[index]
            allocations = []
            energy = 0.0
            bandwidth = 0
            price = 0.0
            reliability = 0.0
            for ms_id, offers in sorted(combination.items()):
                for data in offers.values():
                    ids = data.get('ids', {})
                    chars = data.get('characteristics', {})
                    ra_id = ids.get('ra_id', 'unknown')
                    allocations.append(f"{ms_id}={ra_id}")
                    energy += float(chars.get('energy.consumption', 0) or 0)
                    bandwidth += int(chars.get('host.bandwidth', 0) or 0)
                    price += float(chars.get('pricing.cost', 0) or 0)
                    reliability += float(trust_scores.get(ra_id, 1.0))
            rows.append((
                str(rank),
                combination_name,
                ", ".join(allocations),
                f"{energy:.2f}",
                str(bandwidth),
                f"{price:.2f}",
                f"{reliability:.2f}",
            ))

        if not rows:
            return
        headings = ("Rank", "Combination", "Microservice Allocation", "Energy",
                    "Bandwidth", "Price", "Reliability")
        widths = [
            max(len(headings[index]), *(len(row[index]) for row in rows))
            for index in range(len(headings))
        ]

        def format_row(values):
            return " | ".join(
                f"{value:<{widths[index]}}" for index, value in enumerate(values)
            ).rstrip()

        header = format_row(headings)
        matrix_rows = [format_row(row) for row in rows]
        title = (f"TOP {len(rows)} RANKED COMPILED OFFER COMBINATIONS — "
                 f"APP {job_id}")
        separator = "=" * max(140, len(title), len(header),
                                *(len(row) for row in matrix_rows))
        matrix = "\n".join([
            separator,
            title,
            separator,
            header,
            "-" * len(header),
            *matrix_rows,
            separator,
        ])
        self.logger.info("\n%s", matrix)

    def _find_valid_combinations(self, offers_dict, resources_list, instance_origins=None):
        """Select one complete count-aware capacity offer per requirement."""
        candidates = {}
        for resource in resources_list:
            candidates[resource] = []
            for ra_id, ra_offers in offers_dict.items():
                for registry_offer_id, offer in ra_offers.get(resource, {}).items():
                    instances = self._offer_instances(offer)
                    if registry_offer_id == "colocated" or not instances:
                        continue
                    allocation = {}
                    for index, instance in enumerate(instances, 1):
                        instance = copy.deepcopy(instance)
                        instance['ids']['registry_offer_id'] = registry_offer_id
                        instance_id = instance['ids'].get('offer_id', registry_offer_id)
                        node_name = resource if len(instances) == 1 else f'{resource}-{index}'
                        allocation[node_name] = {instance_id: instance}
                    candidates[resource].append(allocation)
            if not candidates[resource]:
                return {}

        result = {}
        for index, selections in enumerate(product(*(candidates[r] for r in resources_list)), 1):
            combination = {}
            for allocation in selections:
                combination.update(allocation)
            result[f"combination_{index}"] = combination
        return result


    def _handle_selected_offer(self, peer_id, message):
        """
            Ze:
                This function takes the selected offer sent from the main RA, decide: 
                offer generated -> offer accept (reserved -> assigned)
                offer generated -> offer reject (reserve -> free)
                
                Note that when the application is deployed, 
                
                offer accept -> set deploy (assigned -> deployed)
                offer delete / reconfigured -> set undeploy (assigned -> undeploy)
        """
        job_id = message.get('job_id')
        self.logger.info("[STAGE=OFFERS RA=%s APP=%s] Applying selected offer",
                         self.ra_id, job_id)
        if job_id in self.deleted_jobs or job_id in self.pending_deletions:
            return
        the_selected_offer = message.get('offer_info', {})
#        print(f"offer_info received by LR is {the_selected_offer}")

        all_offers = self.capreg.resource_offer_query_all(job_id)
        
#        print(f"[DEBUG]all_offers in capacity registry for job {job_id} is {all_offers}")

        # Ze-TODO: this may be wrong
        # # for all resources
        # for ms_id in all_offers.keys():
        #     # for all offers in the resource
        #     for offer_id in all_offers[ms_id].keys():
        #         # compare whether it should be accepted or rejected
        #         for selected_ms, offers in the_selected_offer.items():
        #             if selected_ms != ms_id:
        #                 continue
        #             for selected_offer_id, data in offers.items():
        #                 offer = all_offers[ms_id][offer_id]
        #                 if selected_offer_id == offer_id:
        #                     self.capreg.resource_offer_accept(offer_id, offer)
        #                 else:
        #                     self.capreg.resource_offer_reject(offer_id, offer)

        selected_by_ms = {}
        for offers in the_selected_offer.values():
            for offer_id, offer_data in offers.items():
                if offer_data.get('ids', {}).get('ra_id') == self.ra_id:
                    ms_id = offer_data['ids']['ms_id']
                    registry_offer_id = offer_data['ids'].get('registry_offer_id', offer_id)
                    selected_by_ms.setdefault(ms_id, set()).add(registry_offer_id)

        for ms_id, offers in all_offers.items():
            selected_ids = selected_by_ms.get(ms_id, set())

            for offer_id, offer in offers.items():
                if offer_id in selected_ids:
                    self.capreg.resource_offer_accept(offer_id, offer)
                else:
                    self.capreg.resource_offer_reject(offer_id, offer)
                    

        self.logger.info("[STAGE=OFFERS RA=%s APP=%s] Selected offers assigned; remaining reservations released",
                         self.ra_id, job_id)
        self._maybe_dump_capacity("selected offers assigned and unselected offers released", job_id)


    def _get_cluster_name(self, job_id):
        """Use cluster-builder identifiers without changing Kubernetes/job IDs."""
        return job_id.replace("-", "_")

    def _get_instance_node_labels(self, job_id, node_info):
        """Restore the original microservice label without changing node identity."""
        labels = dict(node_info.get("node_labels") or {})
        label_key = "labels.swarmchestrate.eu/ms_id"
        if label_key not in labels:
            return labels
        mapping_path = Path("KB") / f"tosca_{job_id}.instances.json"
        try:
            with mapping_path.open() as stream:
                instance_origins = json.load(stream)
        except FileNotFoundError:
            return labels
        labels[label_key] = instance_origins.get(labels[label_key], labels[label_key])
        return labels

    def _handle_create_lead_resource(self, peer_id, message):
        """
            Ze:
            The RA which receives this msg will create the lead resource (LR) VM, k3s cluster, and return the master info to the hub RA.
        """
        job_id = message.get('job_id')
        self.logger.info("[STAGE=DEPLOYMENT RA=%s APP=%s] Lead-node request received from %s",
                         self.ra_id, job_id, peer_id)
        if job_id in self.deleted_jobs or job_id in self.pending_deletions:
            return
        LR = message.get('lead_resource')
        lead_resource_name = message.get('leader_resource_name')
        cluster_name = self._get_cluster_name(job_id)
        instance = message.get('instance', {})
        cloud = message.get('cloud', {})
        k3s_role = instance["k3s_role"]
        node_name = instance["node-name"]
        tosca = message.get('tosca', {})
        self.logger.debug(f"information from instance node name is  {node_name}, {cloud}")
        self.job_capreg_allocated[job_id] = True # set the flag to indicate that the resources for this job have been allocated in the capacity registry, this is used to decide whether we need to release the resource offer when the job is deleted

        offer_info = message.get('offer_info', {})
        self.logger.debug("[STAGE=DEPLOYMENT RA=%s APP=%s] Selected offer payload: %s",
                          self.ra_id, job_id, offer_info)
            # Get the offer info of the resource(s) to deploy
        selected_offer = offer_info[lead_resource_name]
        selected_offer_id, selected_offer_data = next(iter(selected_offer.items()))
        original_ms_id = selected_offer_data['ids']['ms_id']
        lead_resource_offer = {original_ms_id: selected_offer}

        # Ze: Auto_approve is a flag to indicate whether we want to approve the deployment automatically or let user to manually approve it.
        if _os.getenv("AUTO_APPROVE", "false") == "true":
            self.logger.debug("[STAGE=DEPLOYMENT RA=%s APP=%s] AUTO_APPROVE enabled",
                              self.ra_id, job_id)
            time.sleep(2)  # Simulate a brief pause for realism
        else:
            key_to_continue = input("Press a key to continue: ")

        # Ze-done: finish the RA which receives the msg and to create a VM
        if(LR):
        # Ze: if it is the lead resource,
            # 1. creates the LR VM
            # 2. k3s cluster
            # Ze-done; make sure them can be correctly loaded on all clouds (sztaki, edge, aws_us)

            # Get the offer info of the resource(s) to deploy
            lead_resource_offer = {original_ms_id: selected_offer}
            self.logger.debug("[STAGE=DEPLOYMENT RA=%s APP=%s NODE=%s] Lead offer: %s",
                              self.ra_id, job_id, node_name, lead_resource_offer)
            ms_name = next(iter(lead_resource_offer))
            offer_id = next(iter(lead_resource_offer[ms_name]))
            local_offer = self._local_offer(job_id, ms_name, offer_id)
            lead_resource_offer = {ms_name: {offer_id: local_offer}}
            lead_resource_ids = local_offer

            # Get a Sardou object of the CDT
            cdt = Sardou(self.capacity_file)

            # Generate the RDT based on the resource offer info
            rdt = cdt.generate_rdt(lead_resource_offer)

            self.logger.debug(f"rdt is {rdt} \n")

            # Get the cluster info
            cluster_info = Sardou(content=rdt).get_cluster()
            self.logger.debug(f"cluster_info is {cluster_info} \n")
            node_info = next(iter(cluster_info.values()), {})
            self.logger.debug(f"node_info is {node_info} \n")
            # Ze-DONE: dynamically handle capacity type and key path
            # Ze-TODO: why the key for fetching key_name is different across clouds?
            cloud_type = lead_resource_ids["ids"]["res_type"]
            ssh_key_path = node_info.get("ssh_key", "")
            if cloud_type == "edge":
                cloud = cloud_type
            else:
                cloud = node_info.get(
                    "cloud", lead_resource_ids["ids"]["provider_id"]
                )
                if cloud == "openstack":
                    ssh_key_path = node_info.get("key_name", "")
            self.logger.debug(f"cloud is {cloud}, ssh_key path is {ssh_key_path} \n")
            # Ze-TODO: temp_port support, should be replaced by fetching from get_cluster() function
            ssh_port = node_info.get("ssh_port", "22")
            self.logger.debug(f"ssh_port is {ssh_port} \n")
            #if self.ra_id == "UST-RA":
            #    ssh_port = 10001
            #    print(f"[DEBUG] ra_id {self.ra_id} is UST-RA, ssh_port is {ssh_port}\n")
              # general
            ssh_user = node_info.get("ssh_user", "ec2-user")
            labels = self._get_instance_node_labels(job_id, node_info)
            # We need to ensure the ms_id is the same as node_name so that k3s_client migration can perform correctly,
            # However, we must ensure this do not conflict with affinity requirements of the microservice
            # for example, if affinity set to ms_id but labels set of ms_id_index, then the mismatch will prevent deployment.
            # if original_ms_id != node_name:
            # labels['labels.swarmchestrate.eu/ms_id'] = node_name
            assigned_ms_id = labels.get('labels.swarmchestrate.eu/ms_id')
            self.logger.info(
                "[INFO] job_id=%s original_ms_id=%s node_name=%s assigned_ms_id=%s",
                job_id, original_ms_id, node_name, assigned_ms_id,
            )
            #raise SystemExit(1)
            node_labels = [f"{key}={value}" for key, value in labels.items()]
            
            # resource specific configurations for cluster builder's iuputs
            # edge
            ssh_auth_method = node_info.get("ssh_auth_method", "")
            # Ze: This ip is for RA to talk with the edge device
            edge_device_ip = node_info.get("edge_device_ip", "")
            # Ze: This ip is for edge devices to talk with each other
            edge_device_local_ip = node_info.get("edge_device_local_ip", "")

            # aws
            aws_instance_type = node_info.get("instance_type", "")
            aws_ami = node_info.get("ami", "")

            # sztaki openstack
            openstack_image_id = node_info.get("image_id", "")
            openstack_network_id = node_info.get("network_id", "")
            openstack_flavor_name = node_info.get("flavor_name", "")

            self.logger.debug("[STAGE=DEPLOYMENT RA=%s APP=%s NODE=%s] SSH user=%s key=%s",
                              self.ra_id, job_id, node_name, ssh_user, ssh_key_path)

            ports = json.dumps([
                {
                    "from": 0,
                    "to": 65535,
                    "protocol": "tcp",
                    "source": "0.0.0.0/0"
                },
                {
                    "from": 0,
                    "to": 65535,
                    "protocol": "udp",
                    "source": "10.0.0.0/16"
                }
            ])
            master_node_aws = (
                f'{{"cloud": "{cloud}",'
                f'"instance_type": "{aws_instance_type}",'
                f'"ha": false,'
                f'"cluster_name": "{cluster_name}",'
                f'"ami": "{aws_ami}",'
                f'"security_group_id": "",'
                f'"resource_name":"{node_name}",'
                f'"node_labels": {json.dumps(node_labels)},'
                f'"ssh_user": "ec2-user",'
                f'"ssh_key": "{ssh_key_path}",' # Ze: we can make it dynamic later (from capacity/config info) does each provider has its own private key?
                f'"k3s_role": "{k3s_role}",' # Ze: this should be default
                f'"custom_ingress_ports": {ports}}}'
                )

            master_node_openstack = (
                f'{{"cloud": "{cloud}",'
                f'"openstack_flavor_id": "{openstack_flavor_name}",'
                f'"ha": false,'
                f'"openstack_image_id": "{openstack_image_id}",'
                f'"security_group_id": "",'
                f'"volume_size": "10",'
                #f'"floating_ip_pool": "ext-net",'
                f'"network_id": "{openstack_network_id}",'
                f'"cluster_name": "{cluster_name}",'
                f'"resource_name":"{node_name}",'
                f'"node_labels": {json.dumps(node_labels)},'
                f'"ssh_user": "{ssh_user}",'
                #f'"ssh_key_name": "",'
                f'"ssh_key": "{ssh_key_path}",'
                f'"use_block_device": true,'
                f'"k3s_role": "{k3s_role}"}}'
            )
            master_node_edge = (
                f'{{"cloud": "{cloud}",'
                f'"edge_device_ip": "{edge_device_ip}",'
                f'"ha": false,'
                f'"cluster_name": "{cluster_name}",'
                f'"resource_name":"{node_name}",'
                f'"node_labels": {json.dumps(node_labels)},'
                f'"ssh_user": "{ssh_user}",'
                f'"ssh_key": "{ssh_key_path}",'
                f'"ssh_auth_method": "{ssh_auth_method}",'
                f'"ssh_port": "{ssh_port}",'
                f'"k3s_role": "{k3s_role}"}}'
            )
            master_node = {
                "aws": master_node_aws,
                "openstack": master_node_openstack,
                "sztaki": master_node_openstack,  # Add sztaki here
                "edge": master_node_edge
            }[cloud]
            master_node = json.loads(master_node)

            swarmchestrate = Swarmchestrate(template_dir="templates", output_dir="output")
            if self.dry_run:
                self.logger.info("[STAGE=DEPLOYMENT RA=%s APP=%s NODE=%s] Dry run: lead node creation skipped",
                                 self.ra_id, job_id, node_name)
                self.logger.debug("Lead-node configuration: %s",
                                  json.dumps(self._redact_sensitive(master_node), indent=2))
                k3s_token = "dry-run-token"
                cluster_name = self._get_cluster_name(job_id)
                master_ip = "dry-run-ip"
            else:
                self.logger.debug(
                    "[STAGE=DEPLOYMENT RA=%s APP=%s NODE=%s] Cluster-builder lead-node input:\n%s",
                    self.ra_id, job_id, node_name,
                    json.dumps(self._redact_sensitive(master_node), indent=2),
                )
                outputs = swarmchestrate.add_node(master_node, dryrun=self.dry_run)

                k3s_token = outputs.get("k3s_token")
                cluster_name = outputs.get("cluster_name") or cluster_name
                master_ip = outputs.get("master_ip")
            # Add logic to update resource status in the registry based on the result of node creation
            # cap-lib-DONE: assigned -> allocated
            
            res_set = self.capreg.resource_set_get_from_offer(
                selected_offer_id, selected_offer_data)
            if res_set is not None:
                self.capreg.resource_set_deployed(
                    job_id, original_ms_id, res_set["restype"],
                    res_set["resid"], res_set["count"])
            self._maybe_dump_capacity("lead node allocated", job_id)
            
            # Retain credentials locally; the hub triggers deployment after workers finish.
            with self.deployment_lock:
                self.sa_deployment_contexts[job_id] = {
                    'hub_ra': message.get('hub_ra', peer_id),
                    'status': 'waiting',
                    'tosca': tosca, 'offer_info': offer_info,
                    'lead_resource_name': lead_resource_name,
                    'cluster_name': cluster_name, 'master_ip': master_ip,
                    'ssh_user': ssh_user, 'ssh_key_path': ssh_key_path,
                    'ssh_port': ssh_port,
                }

            # Ze-DONE: master_ip will always be a public ip
            # for the edge case, if edge_device_local_ip is present, this means its public ip does not support ports
            # to form a k3s cluster, we need to use the local ip
            # Ze-TODO: however, what if an edge is the master, but cloud is the worker and is not in the edge's local network?
            # We must know this is only a workaround for a single case:
            #   1) the worker node and the master node are in the same local network
            # This won't work in the cases like:
            #   1) the worker node is in other networks, could be cloud or edge of other demonstrators
            #   2) the master node is in a private cloud, in this case we need cloud_device_local_ip as well
            if edge_device_local_ip:
                master_ip = edge_device_local_ip
                self.logger.debug(f"master ip before sending master_info {master_ip} is from edge_device_local_ip")
            else:
                self.logger.debug(f"master ip before sending master_info {master_ip} is not from edge_device_local_ip")
            # Ze: send k3s master info back to the hub RA, so that other RAs can create worker nodes and join the cluster
            msg_master_info = {
                "job_id": job_id,
                "hub_ra": self.peer.peer_id,
                "timestamp": message.get('timestamp'),
                "master_info": { "k3s_token": k3s_token ,"cluster_name": cluster_name, "master_ip": master_ip}
            }
            self._send_deployment_message(message.get('hub_ra'), "MSG_MASTER_INFO", msg_master_info)
            self.logger.info("[STAGE=DEPLOYMENT RA=%s APP=%s NODE=%s] Lead node created; cluster=%s",
                             self.ra_id, job_id, node_name, cluster_name)
 
    def _deploy_sa(self, job_id, context):
        """Prepare SA manifests locally, then deploy them to the master node."""
        cluster_name = context['cluster_name']
        kb_path = Path('KB') / f'{job_id}_tosca.yaml'
        kb_path.parent.mkdir(parents=True, exist_ok=True)
        write_yaml(context['tosca'], str(kb_path))
        folder = Path('output') / f'cluster_{cluster_name}' / f'k3s-{job_id}'
        folder.mkdir(parents=True, exist_ok=True)
        source = Path('k3s')
        if not source.is_dir():
            raise FileNotFoundError(f'SA manifest directory does not exist: {source}')
        _shutil.copytree(source, folder, dirs_exist_ok=True)
        write_tosca_configmap(str(kb_path), output_file=str(folder / '03-configmap-swarm-agent-tosca.yaml'))
        lead = context['lead_resource_name']
        resource_input = {
            'LEADER': lead,
            'Worker': [node for node in context['offer_info'] if node != lead],
        }
        write_swarm_configmap(
            resource_input, application_id=job_id, ra_ip=str(self.hub_ra_ip),
            output_file=str(folder / '04-configmap-swarm-agent-config.yaml'))
        metrics_path = (Path(__file__).resolve().parent.parent
                        / 'simulated_data' / 'simulated_nodes_metrics.json')
        write_simdata_configmap(
            metrics_path, output_file=folder / '05-configmap-swarm-agent-simdata.yaml')
        if self.dry_run:
            self.logger.info("APP %s: dry run; SA files prepared, deployment skipped", job_id)
            return
        builder = Swarmchestrate(template_dir='templates', output_dir='output')
        builder.create_registry_secrets({
            'master_ip': context['master_ip'], 'ssh_user': context['ssh_user'],
            'ssh_private_key_path': context['ssh_key_path'],
            'ssh_port': context['ssh_port'], 'secret_names': ['regcred'],
        })
        builder.deploy_manifests(
            manifest_folder=str(folder.resolve()), master_ip=context['master_ip'],
            ssh_key_path=context['ssh_key_path'], ssh_port=context['ssh_port'],
            ssh_user=context['ssh_user'])

    async def _handle_master_info(self, peer_id, message):
        """Dispatch workers and wait for completion responses before deploying SA."""
        job_id = message.get('job_id')
        with self.deployment_lock:
            if (job_id in self.deleted_jobs or job_id in self.pending_deletions
                    or (job_id in self.pending_deployments
                        and self.pending_deployments[job_id]['phase'] != 'master')):
                return
            offers = self.job_offers[job_id]
            lead = self.lead_resource[job_id]
            lead_ra = next(iter(offers[lead].values()))['ids']['ra_id']
            if peer_id != lead_ra:
                self.logger.warning("APP %s: master info from unexpected RA %r (expected %r)",
                                    job_id, peer_id, lead_ra)
                return
            previous = self.pending_deployments.get(job_id)
            if previous:
                previous['timer'].cancel()
            expected = {node: next(iter(offer.values()))['ids']['ra_id']
                        for node, offer in offers.items() if node != lead}
            pending = {'expected': expected, 'remaining': set(expected),
                       'lead_ra': lead_ra, 'phase': 'workers'}
            self.pending_deployments[job_id] = pending
            self.job_states.setdefault(job_id, {})['state'] = 'Initialising'

            def expire():
                with self.deployment_lock:
                    if (self.pending_deployments.get(job_id) is pending
                            and pending['phase'] in ('workers', 'sa')):
                        self._fail_deployment(job_id, 'Timed out waiting for ' +
                                              (str(sorted(pending['remaining']))
                                               if pending['phase'] == 'workers' else 'SA deployment'))

            timer = threading.Timer(self.config.get('deployment_timeout_seconds', 1800), expire)
            timer.daemon = True
            pending['timer'] = timer
            timer.start()

        async def dispatch(node, ra_id):
            payload = {
                'job_id': job_id, 'hub_ra': self.peer.peer_id,
                'lead_resource': False, 'timestamp': message.get('timestamp'),
                'instance': {
                    'resource': offers[node], 'k3s_role': 'worker', 'node-name': node,
                    'original-ms-id': next(iter(offers[node].values()))['ids']['ms_id'],
                    'offer-id': next(iter(offers[node])),
                },
                'master_info': message['master_info'],
            }
            try:
                await asyncio.to_thread(self._send_deployment_message, ra_id, 'MSG_CREATE_RESOURCE', payload)
            except Exception as exc:
                with self.deployment_lock:
                    self._fail_deployment(job_id, f'Cannot dispatch worker {node}: {exc}')

        await asyncio.gather(*(dispatch(node, ra_id) for node, ra_id in expected.items()))
        self.logger.info("[STAGE=DEPLOYMENT RA=%s APP=%s] Worker requests dispatched: %s",
                         self.ra_id, job_id, len(expected))
        self._maybe_request_sa_deployment(job_id)

    def _send_deployment_message(self, target, message_type, payload):
        """Preserve sender identity for local delivery (P2P loopback omits it)."""
        if target != self.peer.peer_id:
            return self.peer.send(target, message_type, payload)
        handlers = {
            'MSG_CREATE_LEAD_RESOURCE': '_handle_create_lead_resource_request',
            'MSG_MASTER_INFO': '_handle_master_info_cb',
            'MSG_MASTER_FAILED': '_handle_master_failed',
            'MSG_CREATE_RESOURCE': '_handle_create_resource',
            'MSG_RESOURCE_CREATED': '_handle_resource_created',
            'MSG_DEPLOY_SA': '_handle_deploy_sa',
            'MSG_SA_DEPLOYED': '_handle_sa_deployed',
        }
        return getattr(self, handlers[message_type])(self.peer.peer_id, payload)

    def _notify_deployment_result(self, job_id, result, detail):
        """Send the terminal submission result to the original client."""
        client_id = self.job_clients.get(job_id)
        if not client_id:
            return
        payload = {'job_id': job_id, 'swarm_id': job_id, 'ra_id': self.ra_id,
                   'result': result, 'final': True, 'message': detail}
        try:
            self.peer.send(client_id, 'MSG_SUBMIT_RESPONSE', payload)
        except Exception:
            self.logger.exception("APP %s: cannot deliver final result to client %s", job_id, client_id)

    def _track_master_creation(self, job_id, lead_ra):
        with self.deployment_lock:
            pending = {'phase': 'master', 'lead_ra': lead_ra, 'remaining': set()}
            self.pending_deployments[job_id] = pending

            def expire():
                with self.deployment_lock:
                    if self.pending_deployments.get(job_id) is pending:
                        self._fail_deployment(job_id, 'Timed out waiting for master creation')

            timer = threading.Timer(self.config.get('deployment_timeout_seconds', 1800), expire)
            timer.daemon = True
            pending['timer'] = timer
            timer.start()

    def _handle_create_lead_resource_request(self, peer_id, message):
        try:
            self._handle_create_lead_resource(peer_id, message)
        except Exception as exc:
            self.logger.exception("APP %s: master creation failed", message.get('job_id'))
            self._send_deployment_message(message.get('hub_ra', peer_id), 'MSG_MASTER_FAILED', {
                'job_id': message.get('job_id'), 'message': str(exc)})

    def _handle_master_failed(self, peer_id, message):
        job_id = message.get('job_id')
        with self.deployment_lock:
            pending = self.pending_deployments.get(job_id)
            if pending and pending['phase'] == 'master' and pending['lead_ra'] == peer_id:
                self._fail_deployment(job_id, message.get('message', 'Master creation failed'))

    def _fail_deployment(self, job_id, error):
        """Called with deployment_lock held; late responses cannot revive failures."""
        pending = self.pending_deployments.get(job_id)
        if (not pending or pending['phase'] in ('failed', 'done')
                or job_id in self.deleted_jobs or job_id in self.pending_deletions):
            return
        pending['phase'] = 'failed'
        pending['timer'].cancel()
        self.job_states.setdefault(job_id, {})['state'] = 'Failed'
        self.logger.error("[STAGE=DEPLOYMENT RA=%s APP=%s] Deployment failed: %s",
                          self.ra_id, job_id, error)
        self._notify_deployment_result(job_id, 'failure', error)

    def _handle_resource_created(self, peer_id, message):
        job_id = message.get('job_id')
        node = message.get('node_name')
        with self.deployment_lock:
            pending = self.pending_deployments.get(job_id)
            if (not pending or pending['phase'] != 'workers'
                    or job_id in self.deleted_jobs or job_id in self.pending_deletions
                    or node not in pending['remaining']
                    or pending['expected'].get(node) != peer_id):
                return
            if message.get('result') != 'success':
                self._fail_deployment(job_id, f"Worker {node}: {message.get('message', 'Creation failed')}")
                return
            pending['remaining'].remove(node)
            self.logger.info("APP %s: worker %s created; waiting for %s",
                             job_id, node, sorted(pending['remaining']))
        self._maybe_request_sa_deployment(job_id)

    def _maybe_request_sa_deployment(self, job_id):
        with self.deployment_lock:
            pending = self.pending_deployments.get(job_id)
            if (not pending or pending['phase'] != 'workers' or pending['remaining']
                    or job_id in self.deleted_jobs or job_id in self.pending_deletions):
                return
            pending['phase'] = 'sa'
            lead_ra = pending['lead_ra']
        try:
            self._send_deployment_message(lead_ra, 'MSG_DEPLOY_SA', {'job_id': job_id})
        except Exception as exc:
            with self.deployment_lock:
                self._fail_deployment(job_id, f'Cannot request SA deployment: {exc}')

    def _handle_deploy_sa(self, peer_id, message):
        # Deployment can take minutes; keep the P2P callback free to receive messages.
        threading.Thread(target=self._deploy_sa_and_respond,
                         args=(peer_id, message), daemon=True).start()

    def _deploy_sa_and_respond(self, peer_id, message):
        job_id = message.get('job_id')
        with self.deployment_lock:
            context = self.sa_deployment_contexts.get(job_id)
            if (not context or context['hub_ra'] != peer_id
                    or job_id in self.deleted_jobs or job_id in self.pending_deletions):
                return
            if context['status'] == 'deploying':
                return
            response = context.get('response')
            if response is None:
                context['status'] = 'deploying'
        if response is None:
            response = {'job_id': job_id, 'result': 'success'}
            try:
                self._deploy_sa(job_id, context)
            except Exception as exc:
                self.logger.exception("APP %s: SA deployment failed", job_id)
                response.update(result='failure', message=str(exc))
            with self.deployment_lock:
                context['status'] = 'done'
                context['response'] = response
        self._send_deployment_message(peer_id, 'MSG_SA_DEPLOYED', response)

    def _handle_sa_deployed(self, peer_id, message):
        job_id = message.get('job_id')
        with self.deployment_lock:
            pending = self.pending_deployments.get(job_id)
            if (not pending or pending['phase'] != 'sa' or pending['lead_ra'] != peer_id
                    or job_id in self.deleted_jobs or job_id in self.pending_deletions):
                return
            if message.get('result') != 'success':
                self._fail_deployment(job_id, message.get('message', 'SA deployment failed'))
                return
            pending['phase'] = 'done'
            pending['timer'].cancel()
            self.job_states.setdefault(job_id, {})['state'] = 'Running'
            self.logger.info("[STAGE=DEPLOYMENT RA=%s APP=%s] SA deployed; application Running",
                             self.ra_id, job_id)
            self._notify_deployment_result(job_id, 'success', 'All resources created and SA deployed successfully')

    # sync wrapper for the library
    def _handle_master_info_cb(self, peer_id, message):
        import asyncio
        # If we're already in an event loop (typical), schedule it
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            # If no loop is running (rare), run it to completion
            asyncio.run(self._handle_master_info(peer_id, message))
            return

        task = loop.create_task(self._handle_master_info(peer_id, message))

        # optional: log exceptions instead of "Task exception was never retrieved"
        def _log_task_result(t: asyncio.Task):
            exc = t.exception()
            if exc:
                self.logger.exception("Error in _handle_master_info", exc_info=exc)

        task.add_done_callback(_log_task_result)
        
    def _handle_create_resource(self, peer_id, message):

        import threading

        def locked_execution(p_id, msg):
            self._create_worker_and_respond(p_id, msg)

        thread = threading.Thread(
            target=locked_execution,
            args=(peer_id, message),
            daemon=True,
        )
        thread.start()

    def _create_worker_and_respond(self, peer_id, message):
        job_id = message.get('job_id')
        response = {'job_id': job_id,
                    'node_name': message.get('instance', {}).get('node-name'),
                    'result': 'success'}
        try:
            with self.resource_lock:
                if job_id in self.deleted_jobs or job_id in self.pending_deletions:
                    raise RuntimeError('Application is being deleted or has been deleted')
                self._handle_create_resource_blocking(peer_id, message)
        except Exception as exc:
            self.logger.exception("APP %s: worker creation failed", job_id)
            response.update(result='failure', message=str(exc))
        self._send_deployment_message(message.get('hub_ra', peer_id), 'MSG_RESOURCE_CREATED', response)

    def _handle_create_resource_blocking(self, peer_id, message):
        """Process create resource request from LRA"""
        job_id = message.get('job_id')
        if job_id in self.deleted_jobs or job_id in self.pending_deletions:
            return
        if job_id in self.deleted_jobs or job_id in self.pending_deletions:
            return
        self.job_capreg_allocated[job_id] = True  # Mark that we've allocated resources for this job
        instance = message.get('instance', {})
        offer_id, offer_data = next(iter(instance["resource"].items()))
    
        self.logger.debug(f" Offer_data is: mainly to check whether there is resource count? \n {offer_data} \n")
        # 2. Reach into the "ids" block to get the ra_id
        k3s_role = instance["k3s_role"]
       #resource_name = instance["node-name"]
        resource_name = offer_data["ids"]["ms_id"]
        node_name = instance["node-name"]
        self.logger.info("[STAGE=DEPLOYMENT RA=%s APP=%s NODE=%s] Worker-node request received from %s",
                         self.ra_id, job_id, node_name, peer_id)
        master_info = message.get('master_info', {})
        cluster_name = master_info["cluster_name"]
        master_ip = master_info["master_ip"]
        k3s_token = master_info["k3s_token"]
        self.logger.debug("[STAGE=DEPLOYMENT RA=%s APP=%s NODE=%s] role=%s resource=%s cluster=%s master_ip=%s token=<redacted>",
                          self.ra_id, job_id, node_name, k3s_role,
                          resource_name, cluster_name, master_ip)
        # Get the offer info of the resource(s) to deploy
        resource_offer = {resource_name: {offer_id: offer_data}}

        self.logger.debug("[STAGE=DEPLOYMENT RA=%s APP=%s NODE=%s] Worker offer: %s",
                          self.ra_id, job_id, node_name, resource_offer)

        # Get a Sardou object of the CDT
        cdt = Sardou(self.capacity_file)

        # Generate the RDT based on the resource offer info
        rdt = cdt.generate_rdt(resource_offer)
        self.logger.debug(f"rdt is {rdt}\n")
        # Get the cluster info
        cluster_info = Sardou(content=rdt).get_cluster()
        self.logger.debug(f"cluster_info is {cluster_info}\n")
        node_info = next(iter(cluster_info.values()), {})
        labels = self._get_instance_node_labels(job_id, node_info)
        # if resource_name != node_name:
        #    labels['labels.swarmchestrate.eu/ms_id'] = node_name
        node_labels = [f"{key}={value}" for key, value in labels.items()]
        
        ssh_key_path = node_info.get("ssh_key", "")

        # dynamic cloud handling
        cloud_type = offer_data["ids"]["res_type"]
        if cloud_type == "edge":
            cloud = cloud_type
        else:
            cloud = node_info.get("cloud", offer_data["ids"]["provider_id"])
            if cloud == "openstack":
                ssh_key_path = node_info.get("key_name", "")
        
        self.logger.debug(f"cloud is {cloud}, ssh_key path is {ssh_key_path} \n")
        # general
        ssh_user = node_info.get("ssh_user", "ubuntu")
        ssh_port = node_info.get("ssh_port", "22")

        # edge
        ssh_auth_method = node_info.get("ssh_auth_method", "")
        edge_device_ip = node_info.get("edge_device_ip", "")

        # aws
        aws_instance_type = node_info.get("instance_type", "")
        aws_ami = node_info.get("ami", "")

        # sztaki openstack
        openstack_image_id = node_info.get("image_id", "")
        openstack_network_id = node_info.get("network_id", "")
        openstack_flavor_name = node_info.get("flavor_name", "")

        
        
        # The hub sends one message for each selected offer, so this call
        # creates exactly one node even when the SAT requests several hosts.
        for i in range(1):
            self.logger.debug(f"cloud is {cloud}")
            # One selected offer creates one node; the hub supplies its unique name.
            worker_node_aws = (
                    f'{{"cloud": "aws",' # Ze: we can make it dynamic fetch from offer. Each RA could access multiple providers so this cannot be collected from config file
                    f'"instance_type": "{aws_instance_type}",'
                    f'"ha": false,'
                    f'"ami": "{aws_ami}",' # Ze: we can make it dynamic later (from capacity/config info) does each provider has its own ami?
                    f'"security_group_id": "",' # Ze: we can make it dynamic later from cluster-builder lib
                    f'"resource_name":"{node_name}",' # Ze: to think about how to name
                    f'"node_labels": {json.dumps(node_labels)},'
                    f'"ssh_user": "ec2-user",' # Ze: we can make it dynamic later (from capacity/config info) does each provider has its own ssh user?
                 #   f'"ssh_key_name": "",' # Ze: we can make it dynamic later (from capacity/config info) Does each provider has its own key pair?
                    f'"ssh_key": "{ssh_key_path}",' # Ze: we can make it dynamic later (from capacity/config info) does each provider has its own private key?
                    f'"k3s_role": "{k3s_role}",' # Ze: this should be default
                    f'"k3s_token": "{k3s_token}",'
                    f'"master_ip": "{master_ip}",'
                    f'"cluster_name": "{cluster_name}"}}'
                )

            worker_node_openstack = (
                    f'{{"cloud": "{cloud}",'
                    f'"openstack_flavor_id": "{openstack_flavor_name}",'
                    f'"ha": false,'
                    f'"openstack_image_id": "{openstack_image_id}",'
                    #f'"security_group_id": "",'
                    f'"volume_size": "10",'
                    #f'"floating_ip_pool": "ext-net",'
                    f'"network_id": "{openstack_network_id}",'
                    f'"resource_name":"{node_name}",'
                    f'"node_labels": {json.dumps(node_labels)},'
                    f'"ssh_user": "{ssh_user}",'
                    #f'"ssh_key_name": "",'
                    f'"ssh_key": "{ssh_key_path}",'
                    f'"use_block_device": true,'
                    f'"k3s_role": "worker",'
                    f'"k3s_token": "{k3s_token}",'
                    f'"master_ip": "{master_ip}",'
                    f'"cluster_name": "{cluster_name}"}}'
                )

            worker_node_edge = (
                    f'{{"cloud": "{cloud}",'
                    f'"edge_device_ip": "{edge_device_ip}",'
                    f'"ha": false,'
                    f'"resource_name":"{node_name}",'
                    f'"node_labels": {json.dumps(node_labels)},'
                    f'"ssh_user": "{ssh_user}",'
                    f'"ssh_key": "{ssh_key_path}",'
                    f'"ssh_auth_method": "{ssh_auth_method}",'
                    f'"k3s_role": "worker",'
                    f'"k3s_token": "{k3s_token}",'
                    f'"master_ip": "{master_ip}",'
                    f'"ssh_port": "{ssh_port}",'
                    f'"cluster_name": "{cluster_name}"}}'
                )
            worker_node = {
                    "aws": worker_node_aws,
                    "openstack": worker_node_openstack,
                    "edge": worker_node_edge
                }[cloud]
            self.logger.debug("[STAGE=DEPLOYMENT RA=%s APP=%s NODE=%s] SSH user=%s key=%s",
                              self.ra_id, job_id, node_name, ssh_user, ssh_key_path)
            
            worker_node = json.loads(worker_node)
            swarmchestrate = Swarmchestrate(template_dir="templates", output_dir="output")
            if self.dry_run:
                self.logger.info("[STAGE=DEPLOYMENT RA=%s APP=%s NODE=%s] Dry run: worker creation skipped",
                                 self.ra_id, job_id, node_name)
                self.logger.debug("Worker-node configuration: %s",
                                  json.dumps(self._redact_sensitive(worker_node), indent=2))
            else:
                self.logger.debug(
                    "[STAGE=DEPLOYMENT RA=%s APP=%s NODE=%s] Cluster-builder worker input:\n%s",
                    self.ra_id, job_id, node_name,
                    json.dumps(self._redact_sensitive(worker_node), indent=2),
                )
                swarmchestrate.add_node(worker_node, dryrun=self.dry_run)

            res_set = self.capreg.resource_set_get_from_offer(
                offer_id, offer_data)
            if res_set is not None:
                self.capreg.resource_set_deployed(
                    job_id, resource_name, res_set["restype"],
                    res_set["resid"], res_set["count"])
            self._maybe_dump_capacity(f"worker node {node_name} allocated", job_id)
            self.logger.info("[STAGE=DEPLOYMENT RA=%s APP=%s NODE=%s] Worker node created; cluster=%s",
                             self.ra_id, job_id, node_name, cluster_name)
        

    # # Ze-done: finish the RA which receives the msg and to create a VM
    #     self.logger.info(f"RA {self.ra_id} instantiates resource {resource_name} for job {job_id}")

    def connect_to_network(self):
        """Connect to P2P network using bootstrap peers"""
        if not self.bootstrap_peers:
            self.logger.info("No bootstrap peers configured - running as hub")
            return

        # Connect to configured bootstrap peers
        for peer_address in self.bootstrap_peers:
            try:
                host, port = peer_address.split(':')
                port = int(port)
                self.logger.info(f"Connecting to bootstrap peer: {host}:{port}")
                self.peer.enter(host, port)
            except (ValueError, Exception) as e:
                self.logger.error(f"Failed to connect to {peer_address}: {e}")

    def start(self):
        """Start the Resource Agent"""
        try:
            self.logger.info(f"Starting Resource Agent: {self.ra_id}")
            self.initialize_peer()
            self.connect_to_network()
            self.is_running = True
            self.logger.info(f"RA {self.ra_id} is now running and ready to accept connections...")
            self.peer.start()
        except KeyboardInterrupt:
            self.logger.info("Shutdown requested by user")
            self.stop()
        except Exception as e:
            self.logger.error(f"Failed to start RA: {e}")
            self.is_running = False
            raise

    def stop(self):
        """Stop the Resource Agent"""
        self.logger.info(f"Stopping Resource Agent: {self.ra_id}")
        self.is_running = False
        if self.peer:
            self.peer.stop()

    def get_status(self) -> Dict[str, Any]:
        """Get current status of the Resource Agent"""
        return {
            "ra_id": self.ra_id,
            "universe_id": self.universe_id,
            "is_running": self.is_running,
            "p2p_port": self.p2p_port,
            "api_port": self.api_port,
            "bootstrap_peers": self.bootstrap_peers,
            "provider": self.credentials.get('provider'),
            "capacity_loaded": bool(self.capacity)
        }
