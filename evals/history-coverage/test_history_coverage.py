"""Unit checks for the pure rules in history_coverage.py. Runs on Actions only."""
import collections
import unittest

import history_coverage as hc

OK = ('OK', '')


def entry(keys, labels=()):
    return {'keys': collections.Counter(keys), 'labels': collections.Counter(labels), 'scenarios': set()}


class RuleTests(unittest.TestCase):
    def test_camel_to_snake_matches_rust_handler_names(self):
        self.assertEqual(hc.camel_to_snake('GetDLQMessages'), 'get_dlq_messages')
        self.assertEqual(hc.camel_to_snake('DeleteDLQTasks'), 'delete_dlq_tasks')
        self.assertEqual(hc.camel_to_snake('ReplicateEventsV2'), 'replicate_events_v2')
        self.assertEqual(hc.camel_to_snake('GetWorkflowExecutionRawHistoryV2'),
                         'get_workflow_execution_raw_history_v2')
        self.assertEqual(hc.camel_to_snake('PollWorkflowExecutionTimeSkipping'),
                         'poll_workflow_execution_time_skipping')

    def test_normalize_strips_per_run_ids_only(self):
        text = 'workflow execution not found for workflow ID "5ecd1295-ffc7-4368-b39b-0319c6d7897c"'
        self.assertEqual(hc.normalize(text), 'workflow execution not found for workflow ID "<uuid>"')
        self.assertEqual(hc.normalize('Workflow task not found.'), 'Workflow task not found.')

    def test_compare_states(self):
        self.assertEqual(hc.compare(None, None, False), ('absent', []))
        self.assertEqual(hc.compare(entry([OK]), None, False)[0], 'one-sided')
        self.assertEqual(hc.compare(entry([OK]), entry([('Internal', 'x')]), False)[0], 'divergent')
        self.assertEqual(hc.compare(entry([OK]), entry([OK, OK]), False), ('paired', ['count-mismatch']))
        self.assertEqual(hc.compare(entry([OK]), entry([OK]), False), ('paired', []))

    def test_peer_counts_alone_do_not_set_label_mismatch(self):
        peer_ok = ('frontend', 'OK', '')
        g = entry([peer_ok, peer_ok], [(peer_ok, 'a'), (peer_ok, 'a')])
        r = entry([peer_ok], [(peer_ok, 'a')])
        self.assertEqual(hc.compare(g, r, True), ('paired', ['count-mismatch']))

    def test_peer_label_mismatch_is_flagged_not_divergent(self):
        peer_ok = ('frontend', 'OK', '')
        g = entry([peer_ok], [(peer_ok, 'a')])
        r = entry([peer_ok], [(peer_ok, 'b')])
        self.assertEqual(hc.compare(g, r, True), ('paired', ['label-mismatch']))

    def test_priority_rules(self):
        self.assertEqual(hc.priority('DIVERGENT', 0, False, set()), 'P0')
        self.assertEqual(hc.priority('UNTESTED', 3, False, set()), 'P0')
        self.assertEqual(hc.priority('UNTESTED', 0, False, set()), 'P2')
        self.assertEqual(hc.priority('PAIRED_SUCCESS_AND_REJECTION', 2, True, set()), 'covered')
        self.assertEqual(hc.priority('PAIRED_SUCCESS_AND_REJECTION', 2, True, {'label-mismatch'}), 'P1')
        self.assertEqual(hc.priority('PAIRED_SUCCESS_ONLY', 1, True, set()), 'P1')
        self.assertEqual(hc.priority('PAIRED_REJECTION_ONLY', 0, True, set()), 'P3')


if __name__ == '__main__':
    unittest.main()
