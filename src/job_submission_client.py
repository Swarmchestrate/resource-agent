#!/usr/bin/env python3
"""
Swarmchestrate Client
Submits resource requests to RA network and compiles responses
"""
from email import message
from datetime import date
from typing import Any
import json
import yaml
import time
import logging
import sys
import random
from pathlib import Path
from itertools import product
from swchp2pcom import SwchPeer
from twisted.internet import reactor



def to_json_safe(value):
    """Return a copy of parsed YAML with dates as ISO strings.

    YAML turns an unquoted 2026-03-12 into a date object, which the P2P
    library cannot serialise to JSON. datetime is a subclass of date.
    """
    if isinstance(value, dict):
        return {to_json_safe(key): to_json_safe(item) for key, item in value.items()}
    if isinstance(value, list):
        return [to_json_safe(item) for item in value]
    if isinstance(value, date):
        return value.isoformat()
    return value


class SwarmchestrateClient:
    """Client for submitting requests to RA network via hub"""

    def __init__(self, client_id="job-client"):
        self.client_id = client_id
        self.peer = None
        self.job_responses = {}
        self.job_complete = False

        # Setup minimal logging
        logging.basicConfig(level=logging.WARNING)
        self.logger = logging.getLogger(f"JobClient-{client_id}")

    def load_tosca(self, file_path):
        """Load tosca.yaml file with path resolution"""
        try:
            path = Path(file_path)

            # Resolve relative paths when running from src directory
            if Path.cwd().name == 'src' and not path.is_absolute() and not str(file_path).startswith('../'):
                path = Path("../") / file_path

            if not path.exists():
                print(f"File not found: {path.resolve()}")
                return None

            with open(path, 'r') as f:
                yaml_data = to_json_safe(yaml.safe_load(f))
            json.dumps(yaml_data)  # Fail here, not after joining the network

            if yaml_data:
                print(f"Loaded {len(yaml_data)} resource requests from ask.yaml")
                # Generate resource summary
                resource_details = []
                for name, data in yaml_data.items():
                    count = data.get('count', 1) if isinstance(data, dict) else 1
                    capabilities = data.get('capabilities', {}) if isinstance(data, dict) else {}
                    category_count = len(capabilities)
                    resource_details.append(f"{name}(×{count}, {category_count} requirements)")
                print(f"📋 Resources: {', '.join(resource_details)}")
            else:
                print("YAML data is None or empty")

            return yaml_data


        except Exception as e:
            print(f"Failed to load ask.yaml: {e}")
            return None
 #   def _register_message_handlers(self):
 #       """Register handlers for different message types"""


    def stop_client(self):
        print("[DEBUG] Leaving P2P network and stopping client")
        try:
            self.peer.leave()
        finally:
            if reactor.running:
                reactor.callLater(2, reactor.stop)

    def _enter_network(self, hub_host, hub_port, on_entered, action):
        """Join via the hub and send the request; report any failure and stop."""
        def on_error(failure):
            print(f"[ERROR] {action} failed: {failure.getErrorMessage()}")
            self.stop_client()

        entering = self.peer.enter(hub_host, hub_port)
        entering.addCallback(lambda _: on_entered())
        entering.addErrback(on_error)
        self.peer.start()

    def handle_client_request(self, request_path):
        try:
            with open(request_path, 'r') as f:
                request_data = yaml.safe_load(f)

            request_type = request_data.get('request_type', '')
            job_id = request_data.get('job_id', '')
            tosca_path = request_data.get('tosca_path', '')
            hub_host = request_data.get('hub_host', '')
            hub_port = request_data.get('hub_port', 5000)
            gw_RA_id = request_data.get('gw_RA_id', '')

            if request_type == 'submit':
                return self.submit_job(tosca_path, hub_host, hub_port, gw_RA_id)
            elif request_type == 'delete':
                return self.delete_job(job_id, hub_host, hub_port, gw_RA_id)
            elif request_type == 'delete_all':
                return self.delete_job_all(hub_host, hub_port, gw_RA_id)
            elif request_type == 'query':
                return self.get_job_status(job_id, hub_host, hub_port, gw_RA_id)
            elif request_type == 'query_all':
                return self.get_job_status_all(hub_host, hub_port, gw_RA_id)
            else:
                print(f"Unknown request type: {request_type}")
                return False

        except Exception as e:
            print(f"Failed to handle client request: {e}")
            return False

    def get_job_status_all(self, hub_host="", hub_port=5000, gw_RA_id=""):
        """Query job status from RA network via hub"""
        print("Swarmchestrate Job Status Query Client")
        print("=" * 60)

        # Initialize P2P client
        self.peer = SwchPeer(
            peer_id=self.client_id,
            enable_rejoin=False,
            metadata={"peer_type": "JOB_CLIENT", "client_id": self.client_id}
        )
        # Ze-done: client should stop, this is not happening yet, in the no jobs case
        def _handle_query_response(peer_id: str, message: dict[str, Any]):
            """Handle job status query responses from RA"""
            print(f"Received job status response from {peer_id}")

            job_id = message.get("job_id")
            status = message.get("state")
            last_job = message.get("last_job", False)

            if status == "unknown":
                print(f"[DEBUG] Job {job_id} not found")
            else:
                print(f"[DEBUG] Job {job_id} status: {status}")

            if last_job:
                self.stop_client()

        self.peer.register_message_handler("MSG_STATE_INFO", _handle_query_response)


        # Process the message as needed
        # For example, update job status in internal records
        def on_entered():
            print(f"Connected to hub {hub_host}:{hub_port}")

            # Find Gateway RA
            hub_ras = self.peer.find_peers({"peer_type": "RA", "ra_id": gw_RA_id})
            if not hub_ras:
                print("Gateway RA {}", {gw_RA_id}, "} not found!")
                return

            hub_ra_id = hub_ras[0]
            print(f"Connected to hub: {hub_ra_id}")

            # Create job status query message
            query_message = {
                #"job_id": job_id,
                "client_id": self.client_id,
                "timestamp": time.time(),
                "action": "query_job_status_all"
            }

            print("Sending job status query all to the selected RA...")
            self.peer.send(hub_ra_id, "MSG_JOB_STATUS_QUERY_ALL", query_message)
            print("Job status query all submitted.")

        try:
            self._enter_network(hub_host, hub_port, on_entered, "Job status query")

        except Exception as e:
            self.logger.error(f"Failed to connect: {e}")
            return False


    def get_job_status(self, job_id, hub_host="", hub_port=5000, gw_RA_id=""):
        """Query job status from RA network via hub"""
        print("Swarmchestrate Job Status Query Client")
        print("=" * 60)

        # Initialize P2P client
        self.peer = SwchPeer(
            peer_id=self.client_id,
            enable_rejoin=False,
            metadata={"peer_type": "JOB_CLIENT", "client_id": self.client_id}
        )

        def _handle_query_response(peer_id: str, message: dict[str, Any]):
            """Handle job status query responses from RA"""
            print(f"Received job status response from {peer_id}")
            job_id = message.get('job_id')
            status = message.get('state')
            if status == "unknown":
                print(f"[DEBUG] Job {job_id} not found")
            else:
                print(f"[DEBUG] Job {job_id} status: {status}")
            self.stop_client()

        self.peer.register_message_handler("MSG_STATE_INFO", _handle_query_response)


        # Process the message as needed
        # For example, update job status in internal records
        def on_entered():
            print(f"Connected to hub {hub_host}:{hub_port}")

            # Find Gateway RA
            hub_ras = self.peer.find_peers({"peer_type": "RA", "ra_id": gw_RA_id})
            if not hub_ras:
                print("Gateway RA {}", {gw_RA_id}, "} not found!")
                return

            hub_ra_id = hub_ras[0]
            print(f"Connected to hub: {hub_ra_id}")

            # Create job status query message
            query_message = {
                "job_id": job_id,
                "client_id": self.client_id,
                "timestamp": time.time(),
                "action": "query_job_status"
            }

            print("Sending job status query to the selected RA...")
            self.peer.send(hub_ra_id, "MSG_JOB_STATUS_QUERY", query_message)
            print("Job status query submitted.")

        try:
            self._enter_network(hub_host, hub_port, on_entered, f"Job {job_id} status query")

        except Exception as e:
            self.logger.error(f"Failed to connect: {e}")
            return False

    def delete_job(self, job_id, hub_host="", hub_port=5000, gw_RA_id=""):
        """Delete job from RA network via hub"""
        print("Swarmchestrate Job Deletion Client")
        print("=" * 60)

        # Initialize P2P client
        self.peer = SwchPeer(
            peer_id=self.client_id,
            enable_rejoin=False,
            metadata={"peer_type": "JOB_CLIENT", "client_id": self.client_id}
        )

        def _handle_delete_response(peer_id: str, message: dict[str, Any]):
            """Handle responses from RA"""
            print("[DEBUG] MSG_DELETE_RESPONSE received")
            print("[DEBUG] peer_id:", peer_id)
            print("[DEBUG] message:", message)

            self.logger.info(f"Received job delete response from {peer_id}")

            job_id = message.get("job_id")
            result = message.get("result")

            if result == "failure":
                print(f"[ERROR] Job {job_id} deletion failed: {message.get('message', 'Unknown error')}")
                # self.logger.error(
                #     f"Job {job_id} deletion failed, not found or already deleted"
                # )
                self.stop_client()
                return

            print(f"[DEBUG] Job {job_id} deletion succeeded")
            self.logger.info(f"Job {job_id} deletion succeeded")

            self.stop_client()

        self.peer.register_message_handler("MSG_DELETE_RESPONSE", _handle_delete_response)

        def on_entered():
            print(f"Connected to hub {hub_host}:{hub_port}")

            # Find Gateway RA
            hub_ras = self.peer.find_peers({"peer_type": "RA", "ra_id": gw_RA_id})
            if not hub_ras:
                print("Gateway RA {}", {gw_RA_id}, "} not found!")
                return

            hub_ra_id = hub_ras[0]
            print(f"Connected to hub: {hub_ra_id}")

            # Create job deletion message
            delete_message = {
                "job_id": job_id,
                "client_id": self.client_id,
                "timestamp": time.time(),
                "action": "delete_job"
            }

            print("Sending job deletion request to the selected RA...")
            self.peer.send(hub_ra_id, "MSG_JOB_DELETE", delete_message)
            print("Job deletion request submitted.")

        try:
            self._enter_network(hub_host, hub_port, on_entered, f"Job {job_id} deletion")

        except Exception as e:
            self.logger.error(f"Failed to connect: {e}")
            return False


    def delete_job_all(self, hub_host="", hub_port=5000, gw_RA_id=""):
        """Delete all jobs from RA network via hub"""
        print("Swarmchestrate Job Deletion Client")
        print("=" * 60)

        # Initialize P2P client
        self.peer = SwchPeer(
            peer_id=self.client_id,
            enable_rejoin=False,
            metadata={"peer_type": "JOB_CLIENT", "client_id": self.client_id}
        )
        # Ze-TODO: client should stop, this is not happening yet
        def _handle_delete_all_response(peer_id: str, message: dict[str, Any]):
            """Handle responses from RA"""
            print("[DEBUG] MSG_DELETE_ALL_RESPONSE received")
            print("[DEBUG] peer_id:", peer_id)
            print("[DEBUG] message:", message)

            self.logger.info(f"Received job delete all response from {peer_id}")

            job_id = message.get("job_id")
            result = message.get("result")
            last_job = message.get("last_job", False)

            # Ze-TODO: should return the exact job id if exists
            if result == "failure":
                print(f"[ERROR] Job deletion failed: {message.get('message', 'Unknown error')}")
                # self.logger.error(
                #     f"Job {job_id} deletion failed, not found or already deleted"
                # )
                if last_job:
                    self.stop_client()
                return

            print(f"[DEBUG] Job {job_id} deletion completed")
            self.logger.info(f"Job deletion all succeeded")
            if last_job:
                self.stop_client()

        self.peer.register_message_handler("MSG_DELETE_ALL_RESPONSE", _handle_delete_all_response)

        def on_entered():
            print(f"Connected to hub {hub_host}:{hub_port}")

            # Find Gateway RA
            hub_ras = self.peer.find_peers({"peer_type": "RA", "ra_id": gw_RA_id})
            if not hub_ras:
                print("Gateway RA {}", {gw_RA_id}, "} not found!")
                return

            hub_ra_id = hub_ras[0]
            print(f"Connected to hub: {hub_ra_id}")

            # Create job deletion message
            delete_message = {
                #"job_id": job_id,
                "client_id": self.client_id,
                "timestamp": time.time(),
                "action": "delete_job_all"
            }

            print("Sending request to delete all jobs to the selected RA...")
            self.peer.send(hub_ra_id, "MSG_JOB_DELETE_ALL", delete_message)
            print("All Job deletion request submitted.")

        try:
            self._enter_network(hub_host, hub_port, on_entered, "Job deletion")

        except Exception as e:
            self.logger.error(f"Failed to connect: {e}")
            return False


    def _handle_submit_response(self, peer_id: str, message: dict[str, Any]):
        """Remain connected after acceptance; stop on the terminal deployment result."""
        if self.job_complete:
            return
        result = message.get('result')
        job_id = message.get('job_id')
        self.swarm_id = message.get('swarm_id') or job_id or getattr(self, 'swarm_id', None)
        detail = message.get('message', '')
        if result == 'accepted' or message.get('final') is False:
            self.logger.info("Application %s accepted; waiting for deployment: %s", job_id, detail)
            print(f"Application {self.swarm_id} accepted; waiting for deployment.")
            return
        if result not in ('success', 'failure'):
            self.logger.warning("Unexpected submission response from %s: %s", peer_id, message)
            return
        self.submission_result = message
        self.job_complete = True
        if result == 'failure':
            self.logger.error("Application %s failed: %s", job_id, detail)
            print(f"[ERROR] Application {self.swarm_id} failed: {detail}")
        else:
            self.logger.info("Application %s deployment succeeded: %s", job_id, detail)
            print(f"Application {self.swarm_id} deployment succeeded: {detail}")
        self.stop_client()

    def submit_job(self, tosca_path, hub_host="", hub_port=5000, gw_RA_id=""):
        """Submit job to RA network via hub"""
        ask_data = self.load_tosca(tosca_path)

        if not ask_data:
            return False

        print(ask_data)
        print("Swarmchestrate Job Submission Client")
        print("=" * 60)


        # Initialize P2P client
        self.peer = SwchPeer(
            peer_id=self.client_id,
            enable_rejoin=False,
            metadata={"peer_type": "JOB_CLIENT", "client_id": self.client_id}
        )

        # Register response handler
        self.job_complete = False
        self.submission_result = None
        self.peer.register_message_handler("MSG_SUBMIT_RESPONSE", self._handle_submit_response)
        #self.peer.register_message_handler("MSG_SWARM_ID_RESPONSE", self._handle_swarm_id_response)

        def _handle_swarm_id_response(peer_id: str, message: dict[str, Any]):
            print("[DEBUG] MSG_SWARM_ID_RESPONSE received")
            print("[DEBUG] peer_id:", peer_id)
            print("[DEBUG] message:", message)

            self.logger.info(f"Received SWARM ID response from {peer_id}")
            swarm_id = message.get("swarm_id")

            if not swarm_id:
                print("[ERROR] Failed to receive SWARM ID")
                self.logger.error("Failed to receive SWARM ID")
                return

            self.swarm_id = swarm_id
            print(f"[DEBUG] Received SWARM ID: {swarm_id}")
            self.logger.info(f"Received SWARM ID: {swarm_id}")

        self.peer.register_message_handler("MSG_SWARM_ID_RESPONSE", _handle_swarm_id_response)

        def on_entered():
            print(f"Connected to hub {hub_host}:{hub_port}")

            # Find Gateway RA
            hub_ras = self.peer.find_peers({"peer_type": "RA", "ra_id": gw_RA_id})
            if not hub_ras:
                print("Gateway RA {}", {gw_RA_id}, "} not found!")
                return

            hub_ra_id = hub_ras[0]
            print(f"Connected to hub: {hub_ra_id}")

            # Create job submission message
            job_message = {
                "job_id": f"job_{int(time.time())}",
                "client_id": self.client_id,
                "tosca": ask_data,
                "timestamp": time.time(),
                "action": "broadcast_job"
            }

            print("Sending job to the selected RA...")
            self.peer.send(hub_ra_id, "MSG_JOB_SUBMIT", job_message)
            print("Job submitted.")

        try:
            self._enter_network(hub_host, hub_port, on_entered, "Job submission")

        except Exception as e:
            self.logger.error(f"Failed to connect: {e}")
            return False





def main():
    if len(sys.argv) < 2:
        sys.exit("Error: One parameter is required: {Path of client_request.yaml file}")

    request_yaml_path = sys.argv[1]
    client = SwarmchestrateClient()
    # Ze: How to implement this? submit a file, which defines the action and contains required information?
    client.handle_client_request(request_yaml_path)

if __name__ == "__main__":
    main()


#Reference
"""

request_type:
"
 this will be used to define the request action
 1. submit(tosca_path): submit a job's tosca
 2. delete(job_id): delete a job's deployment
 3. query(job_id): query the state of a job: deploying, deployed, failed, terminated, none
 4. delete_all: delete all jobs
 5. query_all: query the states of all jobs
"

job_id:
"
 the job id, this will be used for deleting a job
 or querying the state of a job
"

tosca_path:
"
 the path where the submitted tosca locates
 this will only be used for job submition
"
"""
