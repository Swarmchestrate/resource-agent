"""Count expansion tests; cloud and YAML dependencies are not required."""

import ast
from copy import deepcopy
import json
import os
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import Mock, patch
import sys
import types

from sat_expansion import expand_sat_counts


def microservice(count=1):
    return {'type': 'swch:Microservice', 'properties': {'replicas': 2},
            'requirements': [{'host': {'count': count, 'node_filter': {'cpu': 2}}}]}


def example(count=3):
    return {'service_template': {
        'node_templates': {'details': microservice(count),
                           'frontend': microservice(count),
                           'ratings': microservice(),
                           'banner': {'type': 'swch:File'}},
        'policies': [{'frontend_colocation': {
            'type': 'swch:Scheduling.Colocation', 'targets': ['details', 'frontend']}}]}}


def agent_class():
    tree = ast.parse(Path(__file__).with_name('ra_base.py').read_text())
    cls = next(node for node in tree.body if isinstance(node, ast.ClassDef)
               and node.name == 'ResourceAgent')
    names = {'_get_cluster_name', '_process_job_requirements', '_local_offer',
             '_encrypt_resource_offers',
             '_find_valid_combinations', '_get_instance_node_labels',
             '_handle_create_lead_resource', '_handle_create_resource_blocking',
             '_handle_selected_offer', '_get_trust_scores_for_offers',
             '_offer_instances', '_first_offer_instance',
             '_log_sat_requirements', '_parse_requirement_constraints',
             '_log_resource_responses', '_log_ranked_combinations',
             '_maybe_dump_capacity', '_redact_sensitive',
             '_setting_enabled', '_new_application_id'}
    cls.body = [node for node in cls.body if isinstance(node, ast.FunctionDef)
                and node.name in names]
    # JSON is a YAML subset; use it to exercise file plumbing without PyYAML.
    def write_yaml(data, filename):
        Path(filename).write_text(json.dumps(data))
    scope = {'expand_sat_counts': expand_sat_counts, 'Path': Path, 'json': json,
             'yaml': types.SimpleNamespace(safe_load=json.load, dump=json.dumps),
             'write_yaml': write_yaml, 'time': Mock(),
             'copy': types.SimpleNamespace(deepcopy=deepcopy),
             'product': __import__('itertools').product, '_os': os,
             'datetime': __import__('datetime').datetime, 're': re}
    exec(compile(ast.Module(body=[cls], type_ignores=[]), 'ra_base.py', 'exec'), scope)
    return scope['ResourceAgent']


class ExpansionTests(unittest.TestCase):
    def test_top_ten_ranked_combination_matrix(self):
        agent = agent_class()()
        agent.logger = Mock()
        combinations = {}
        for number in range(1, 12):
            combinations[f'combination_{number}'] = {
                'audio-class': {
                    f'offer-{number}': {
                        'ids': {'ra_id': f'ra-{number}'},
                        'characteristics': {
                            'energy.consumption': number,
                            'host.bandwidth': number * 10,
                            'pricing.cost': number / 10,
                        },
                    }
                }
            }
        ranking = list(reversed(range(11)))
        trust = {f'ra-{number}': 0.9 for number in range(1, 12)}
        agent._log_ranked_combinations('app-1', combinations, ranking, trust)
        matrix = agent.logger.info.call_args.args[1]
        self.assertIn('TOP 10 RANKED COMPILED OFFER COMBINATIONS', matrix)
        self.assertIn('Rank | Combination', matrix)
        self.assertIn('1    | combination_11', matrix)
        self.assertIn('audio-class=ra-11', matrix)
        self.assertNotIn('| combination_1 ', matrix)

    def test_requirement_and_ra_response_summaries(self):
        agent = agent_class()()
        agent.ra_id = 'ra-hub'
        agent.logger = Mock()
        agent._log_sat_requirements('app-1', {
            'audio-class': {
                'expression': ("lambda vals: ((vals['host.num-cpus'] >= 2) and "
                               "(vals['host.mem-size'] >= 4) and "
                               "(vals['resource.type'] == 'cloud') and "
                               "(vals['host.location'] == 'uk'))"),
                'count': 3,
            }
        })
        requirement_log = agent.logger.info.call_args.args
        self.assertEqual(requirement_log[0], '\n%s')
        self.assertIn('SAT RESOURCE REQUIREMENTS', requirement_log[1])
        self.assertIn('Microservice', requirement_log[1])
        self.assertIn('CPU', requirement_log[1])
        self.assertIn('Memory', requirement_log[1])
        self.assertIn('Device Type', requirement_log[1])
        self.assertIn('Location', requirement_log[1])
        self.assertIn('audio-class', requirement_log[1])
        self.assertIn('>= 2', requirement_log[1])
        self.assertIn('cloud', requirement_log[1])
        self.assertIn('uk', requirement_log[1])

        agent.logger.reset_mock()
        agent._log_resource_responses('app-1', 'ra-edge', {
            'audio-class': {'offer-set': [
                {'ids': {'offer_id': 'offer-1', 'res_id': 'edge-a'}},
                {'ids': {'offer_id': 'offer-2', 'res_id': 'edge-b'}},
                {'ids': {'offer_id': 'offer-3', 'res_id': 'edge-c'}},
            ]}
        }, {'audio-class': {'count': 3}})
        response_log = agent.logger.info.call_args.args
        self.assertIn('RA=%s %s MS=%s', response_log[0])
        self.assertEqual(response_log[1:8],
                         ('app-1', 'ra-edge', 'can fulfill', 'audio-class', 3, 1, [3]))
        self.assertEqual(response_log[8], ['edge-a', 'edge-b', 'edge-c'])

        agent.logger.reset_mock()
        agent._log_resource_responses(
            'app-1', 'ra-small', {}, {'audio-class': {'count': 3}})
        unavailable_log = agent.logger.info.call_args.args
        self.assertEqual(unavailable_log[1:],
                         ('app-1', 'ra-small', 'cannot fulfill',
                          'audio-class', 3, 0, [], []))

    def test_application_id_and_log_controls(self):
        agent = agent_class()()
        fixed = __import__('datetime').datetime(2026, 9, 23, 16, 45, 12, 123000)
        self.assertEqual(agent._new_application_id(fixed), 'app-20260923-164512-123')
        with patch.dict(os.environ, {'RA_LOG_LEVEL': 'DEBUG', 'RA_CAPACITY_DUMP': 'true'}):
            self.assertTrue(agent._setting_enabled('RA_CAPACITY_DUMP'))
        self.assertEqual(agent._redact_sensitive({
            'master_ip': '10.0.0.1', 'k3s_token': 'secret-value',
            'nested': {'password': 'pw', 'key_name': 'visible'}}), {
                'master_ip': '10.0.0.1', 'k3s_token': '<redacted>',
                'nested': {'password': '<redacted>', 'key_name': 'visible'}})

        agent.capacity_dump_enabled = False
        agent.ra_id = 'ra-test'
        agent.logger = Mock()
        agent.capreg = Mock()
        agent._maybe_dump_capacity('test', 'app-id')
        agent.capreg.dump_capacity_registry_info.assert_not_called()
        agent.capacity_dump_enabled = True
        agent._maybe_dump_capacity('test', 'app-id')
        agent.capreg.dump_capacity_registry_info.assert_called_once()

    def test_labels_restore_only_known_instances_and_preserve_other_labels(self):
        agent = agent_class()()
        scope = agent._get_instance_node_labels.__globals__
        key = 'labels.swarmchestrate.eu/ms_id'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'KB').mkdir()
            (root / 'KB/tosca_job.instances.json').write_text(json.dumps({
                'audio-class-2': 'audio-class', 'frontend-10': 'frontend',
                'service-2': 'service-2'}))
            scope['Path'] = lambda value: root / value
            for instance, expected in [('audio-class-2', 'audio-class'),
                                       ('frontend-10', 'frontend'),
                                       ('service-2', 'service-2'), ('unknown-3', 'unknown-3')]:
                info = {'node_labels': {key: instance, 'zone': 'uk'}}
                original = deepcopy(info)
                self.assertEqual(agent._get_instance_node_labels('job', info),
                                 {key: expected, 'zone': 'uk'})
                self.assertEqual(info, original)
            self.assertEqual(agent._get_instance_node_labels('missing', info), info['node_labels'])
            self.assertEqual(agent._get_instance_node_labels('job', {}), {})

    def test_builder_receives_original_label_and_unique_name_for_both_roles(self):
        class BuilderReached(Exception):
            pass

        key = 'labels.swarmchestrate.eu/ms_id'
        for role in ('master', 'worker'):
            for provider in ('aws', 'openstack', 'edge'):
                with self.subTest(role=role, provider=provider):
                    agent = agent_class()()
                    agent.ra_id = 'ra'
                    agent.logger = Mock()
                    agent.deleted_jobs = set()
                    agent.pending_deletions = {}
                    agent.job_capreg_allocated = {}
                    agent.capacity_file = 'capacity.yaml'
                    agent.dry_run = False
                    scope = agent._get_instance_node_labels.__globals__
                    info = {'node_labels': {key: 'audio-class-2', 'zone': 'uk'}}
                    scope['Sardou'] = Mock()
                    scope['Sardou'].return_value.get_cluster.return_value = {'node': info}
                    scope['_os'] = Mock()
                    scope['_os'].getenv.return_value = 'true'
                    builder = Mock()
                    builder.return_value.add_node.side_effect = BuilderReached
                    scope['Swarmchestrate'] = builder
                    offer = {'offer': {'ids': {'ms_id': 'audio-class-2', 'offer_id': 'offer',
                                              'res_type': 'edge' if provider == 'edge' else 'cloud',
                                              'provider_id': provider}}}
                    # Private ranking: full offers come from this RA's own registry
                    agent.capreg = Mock()
                    agent.capreg.resource_offer_query_all.return_value = {
                        'audio-class': offer, 'audio-class-2': offer}
                    message = {'job_id': 'ra-aws-job', 'lead_resource': role == 'master',
                               'leader_resource_name': 'audio-class-2',
                               'offer_info': {'audio-class-2': offer},
                               'instance': {'node-name': 'audio-class-2', 'k3s_role': role,
                                            'resource': offer},
                               'master_info': {'cluster_name': 'ra_aws_job', 'master_ip': 'ip', 'k3s_token': 'token'}}
                    with tempfile.TemporaryDirectory() as directory:
                        root = Path(directory)
                        (root / 'KB').mkdir()
                        (root / 'KB/tosca_ra-aws-job.instances.json').write_text(
                            json.dumps({'audio-class-2': 'audio-class'}))
                        scope['Path'] = lambda value: root / value
                        handler = (agent._handle_create_lead_resource if role == 'master'
                                   else agent._handle_create_resource_blocking)
                        with patch('builtins.print'), self.assertRaises(BuilderReached):
                            handler('hub', message)
                    config = builder.return_value.add_node.call_args.args[0]
                    self.assertEqual(config['cluster_name'], 'ra_aws_job')
                    self.assertEqual(config['resource_name'], 'audio-class-2')
                    self.assertEqual(config['node_labels'], [f'{key}=audio-class', 'zone=uk'])

    def test_expansion_preserves_original_and_pairs_colocation(self):
        source = example()
        before = deepcopy(source)
        expanded, origins = expand_sat_counts(source)
        nodes = expanded['service_template']['node_templates']
        self.assertEqual(source, before)
        self.assertEqual(set(nodes), {'details-1', 'details-2', 'details-3',
                                     'frontend-1', 'frontend-2', 'frontend-3',
                                     'ratings', 'banner'})
        for instance, original in origins.items():
            self.assertEqual(nodes[instance]['requirements'][0]['host']['count'], 1)
            self.assertEqual(nodes[instance]['properties']['replicas'], 2)
            self.assertEqual(nodes[instance]['requirements'][0]['host']['node_filter'], {'cpu': 2})
            self.assertIn(original, before['service_template']['node_templates'])
        policies = expanded['service_template']['policies']
        self.assertEqual([next(iter(p.values()))['targets'] for p in policies],
                         [[f'details-{i}', f'frontend-{i}'] for i in range(1, 4)])
        self.assertEqual(expand_sat_counts(source), (expanded, origins))

    def test_default_count_and_non_host_requirements(self):
        source = example(1)
        node = source['service_template']['node_templates']['details']
        del node['requirements'][0]['host']['count']
        node['requirements'].append({'volume': {'node': 'banner'}})
        expanded, origins = expand_sat_counts(source)
        self.assertEqual(origins['details'], 'details')
        self.assertEqual(expanded['service_template']['node_templates']['details']['requirements'],
                         [{'host': {'count': 1, 'node_filter': {'cpu': 2}}},
                          {'volume': {'node': 'banner'}}])

    def test_invalid_counts(self):
        for count in (0, -1, True, 1.5, '3', None):
            with self.subTest(count=count), self.assertRaisesRegex(ValueError, 'positive integer'):
                expand_sat_counts(example(count))

    def test_unequal_colocation_counts(self):
        source = example()
        source['service_template']['node_templates']['frontend'] = microservice(2)
        with self.assertRaisesRegex(ValueError, 'equal host counts'):
            expand_sat_counts(source)

    def test_node_and_policy_collisions(self):
        source = example()
        source['service_template']['node_templates']['details-1'] = microservice()
        with self.assertRaisesRegex(ValueError, 'already exists'):
            expand_sat_counts(source)
        source = example()
        source['service_template']['policies'].append({'frontend_colocation-1': {}})
        with self.assertRaisesRegex(ValueError, 'already exists'):
            expand_sat_counts(source)

    def test_generated_name_length(self):
        source = {'service_template': {'node_templates': {'a' * 63: microservice(2)}}}
        with self.assertRaisesRegex(ValueError, 'exceeds 63'):
            expand_sat_counts(source)

    def test_offer_generation_passes_original_sat_to_count_aware_registry(self):
        agent = agent_class()()
        agent.logger = Mock()
        agent.ra_id = 'ra'
        agent.ra_cap_id = 'cap-ra'
        agent.capacity = {'metadata': {}}
        agent.capreg = Mock()
        returned_offers = {
            'details': {'offer-set': [
                {'ids': {'offer_id': 'offer-1', 'res_id': 'edge-a'}},
                {'ids': {'offer_id': 'offer-2', 'res_id': 'edge-b'}},
            ]}
        }
        agent.capreg.resource_offer_generate_from_SAT_file.return_value = returned_offers
        agent.peer = Mock()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'sat.yaml'
            path.write_text(json.dumps(example()))
            original = path.read_text()
            agent._process_job_requirements('job', 'client', str(path), 'hub',
                                            {'key_id': 'k', 'config_id': 'c'})
            agent.capreg.resource_offer_generate_from_SAT_file.assert_called_once_with('job', str(path))
            self.assertEqual(path.read_text(), original)
            self.assertFalse(path.with_name('sat.instances.json').exists())
            self.assertEqual(agent.peer.send.call_args.args[2]['cap_id'], 'cap-ra')
            complete_offer_logs = [
                call.args for call in agent.logger.info.call_args_list
                if 'Complete offers returned by lib_cap' in call.args[0]
            ]
            self.assertEqual(len(complete_offer_logs), 1)
            self.assertEqual(json.loads(complete_offer_logs[0][3]), returned_offers)

    def test_aggregate_capacity_offer_expands_to_named_node_instances(self):
        agent = agent_class()()
        resources = ['details', 'ratings']
        offers = {'ra': {
            'details': {'details-set': [
                {'ids': {'offer_id': f'offer-{i}', 'ms_id': 'details', 'ra_id': 'ra'}}
                for i in range(1, 4)]},
            'ratings': {'offer-ratings': {'ids': {'ms_id': 'ratings', 'ra_id': 'ra'}}}}}
        combinations = agent._find_valid_combinations(offers, resources)
        self.assertEqual(set(combinations['combination_1']),
                         {'details-1', 'details-2', 'details-3', 'ratings'})
        self.assertEqual(len(combinations), 1)
        for slot in ('details-1', 'details-2', 'details-3'):
            data = next(iter(combinations['combination_1'][slot].values()))
            self.assertEqual(data['ids']['registry_offer_id'], 'details-set')
            self.assertEqual(data['ids']['ms_id'], 'details')
        del offers['ra']['details']
        self.assertEqual(agent._find_valid_combinations(offers, resources), {})

    def test_aggregate_offer_is_an_atomic_candidate(self):
        agent = agent_class()()
        offers = {
            'ra-a': {'details': {'set-a': [
                {'ids': {'offer_id': f'a-{i}', 'ms_id': 'details', 'ra_id': 'ra-a'}}
                for i in range(3)]}},
            'ra-b': {'details': {'set-b': [
                {'ids': {'offer_id': f'b-{i}', 'ms_id': 'details', 'ra_id': 'ra-b'}}
                for i in range(3)]}}}
        combinations = agent._find_valid_combinations(offers, ['details'])
        self.assertEqual(len(combinations), 2)
        for combination in combinations.values():
            self.assertEqual(len(combination), 3)
            self.assertEqual(len({next(iter(v.values()))['ids']['ra_id']
                                  for v in combination.values()}), 1)

    def test_trust_lookup_uses_cap_id_and_queries_shared_cap_once(self):
        agent = agent_class()()
        agent.logger = Mock()
        agent.trust_store = Mock()
        agent.trust_store.get_trust_score.return_value = 0.8
        agent.job_responses = {'job': {
            'ra-a': {'cap_id': 'cap-shared'},
            'ra-b': {'cap_id': 'cap-shared'},
            'ra-c': {'cap_id': None}}}
        combinations = {'combination_1': {
            'details-1': {'a': {'ids': {'ra_id': 'ra-a'}}},
            'details-2': {'b': {'ids': {'ra_id': 'ra-b'}}},
            'ratings': {'c': {'ids': {'ra_id': 'ra-c'}}}}}
        scores = agent._get_trust_scores_for_offers('job', combinations)
        self.assertEqual(scores, {'ra-a': 0.8, 'ra-b': 0.8, 'ra-c': 1.0})
        agent.trust_store.get_trust_score.assert_called_once_with(
            'cap-shared', default=1.0)

    def test_selected_instance_ids_assign_only_their_original_registry_offers(self):
        agent = agent_class()()
        agent.ra_id = 'ra-a'
        agent.logger = Mock()
        agent.deleted_jobs = set()
        agent.pending_deletions = {}
        agent.capreg = Mock()
        aggregate = [{'ids': {'offer_id': key, 'ms_id': 'details'}}
                     for key in ('a', 'b')]
        registry = {'details': {'details-set': aggregate,
                                'unused': {'ids': {'ms_id': 'details'}}}}
        agent.capreg.resource_offer_query_all.return_value = registry
        selected = {'details-1': {'a': {'ids': {'ms_id': 'details', 'ra_id': 'ra-a',
                                                 'registry_offer_id': 'details-set'}}},
                    'details-2': {'b': {'ids': {'ms_id': 'details', 'ra_id': 'ra-a',
                                                 'registry_offer_id': 'details-set'}}}}
        agent._handle_selected_offer('hub', {'job_id': 'job', 'offer_info': selected})
        agent.capreg.resource_offer_accept.assert_called_once_with('details-set', aggregate)
        agent.capreg.resource_offer_reject.assert_called_once_with(
            'unused', registry['details']['unused'])

    def test_worker_uses_unique_node_name_and_deploys_exact_offer(self):
        agent = agent_class()()
        agent.ra_id = 'ra'
        agent.logger = Mock()
        agent.deleted_jobs = set()
        agent.pending_deletions = {}
        agent.job_capreg_allocated = {}
        agent.capacity_file = 'capacity.yaml'
        agent.dry_run = False
        agent.capreg = Mock()
        # Private ranking: workers resolve their full offers from their own registry
        registry = {'details': {
            offer_id: {'ids': {'ms_id': 'details', 'offer_id': offer_id, 'ra_id': 'ra',
                               'res_type': 'cloud', 'provider_id': 'aws'}}
            for offer_id in ('a', 'b')}}
        agent.capreg.resource_offer_query_all.return_value = registry
        agent.capreg.resource_set_get_from_offer.side_effect = lambda offer_id, _: {
            'restype': 'cloud', 'resid': offer_id, 'count': 1}
        scope = agent._handle_create_resource_blocking.__globals__
        scope['Sardou'] = Mock()
        scope['Sardou'].return_value.get_cluster.return_value = {'node': {}}
        builder = Mock()
        scope['Swarmchestrate'] = builder
        for number, offer_id in enumerate(('a', 'b'), 1):
            offer = {'ids': {'ms_id': 'details', 'offer_id': offer_id,
                             'ra_id': 'ra', 'res_type': 'cloud',
                             'provider_id': 'aws'}}
            message = {'job_id': 'job', 'instance': {
                'node-name': f'details-{number}', 'k3s_role': 'worker',
                'resource': {offer_id: offer}},
                'master_info': {'cluster_name': 'job', 'master_ip': 'ip',
                                'k3s_token': 'token'}}
            with patch('builtins.print'):
                agent._handle_create_resource_blocking('hub', message)
        configs = [call.args[0] for call in builder.return_value.add_node.call_args_list]
        self.assertEqual([config['resource_name'] for config in configs],
                         ['details-1', 'details-2'])
        self.assertEqual([config['node_labels'] for config in configs],
                         [['labels.swarmchestrate.eu/ms_id=details']] * 2)
        self.assertEqual([call.args[1]['ids']['offer_id'] for call in
                          agent.capreg.resource_set_get_from_offer.call_args_list],
                         ['a', 'b'])
        self.assertEqual([call.args[3] for call in
                          agent.capreg.resource_set_deployed.call_args_list], ['a', 'b'])


if __name__ == '__main__':
    unittest.main()
