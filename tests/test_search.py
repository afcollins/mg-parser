"""Tests for --search and --list time-window coverage of log events."""

import sys
import tempfile
import types
import unittest
from pathlib import Path


# These tests do not parse YAML. Keep them runnable when the optional
# runtime dependency has not been installed in the test environment.
try:
    import yaml  # noqa: F401
except ModuleNotFoundError:
    sys.modules['yaml'] = types.ModuleType('yaml')

from pod_lifecycle_tracker import PodLifecycleDB, PodLifecycleQuery


class SearchWindowTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        db_path = Path(self._tmp.name) / 'lifecycle.db'
        self.db = PodLifecycleDB(str(db_path))
        self.query = PodLifecycleQuery(self.db)

        # Pod known only from kubelet logs: synthetic UID, log event has
        # no pod_uid, only namespace/name.
        self.db.ensure_pod_exists_by_name('ns-logs', 'log-only-pod', 'node-a')
        self.db.insert_log_event(
            '2026-01-01T01:00:00Z', None, 'log-only-pod', 'ns-logs',
            'node-a', 'kubelet', 'INFO', 'SyncLoop ADD', 'source'
        )

        # Pod known from events.yaml with a real UID.
        self.db.ensure_pod_exists('uid-events', 'ns-events', 'events-pod', 'node-b')
        self.db.insert_event(
            'uid-events', 'ns-events', 'events-pod', '2026-01-01T02:00:00Z',
            'Scheduled', 'message', source_component='default-scheduler'
        )

        # Pod with a real UID that also has log events carrying the UID.
        self.db.ensure_pod_exists('uid-mixed', 'ns-mixed', 'mixed-pod', 'node-c')
        self.db.insert_event(
            'uid-mixed', 'ns-mixed', 'mixed-pod', '2026-01-01T03:00:00Z',
            'Scheduled', 'message', source_component='default-scheduler'
        )
        self.db.insert_log_event(
            '2026-01-01T03:30:00Z', 'uid-mixed', 'mixed-pod', 'ns-mixed',
            'node-c', 'kubelet', 'INFO', 'uid-matched log event', 'source'
        )

        # Pod entirely outside the search window.
        self.db.ensure_pod_exists_by_name('ns-early', 'early-pod', 'node-a')
        self.db.insert_log_event(
            '2025-12-31T23:00:00Z', None, 'early-pod', 'ns-early',
            'node-a', 'kubelet', 'INFO', 'too early', 'source'
        )

        self.db.commit()

    def tearDown(self):
        self.db.close()
        self._tmp.cleanup()

    def test_search_includes_pods_known_only_from_logs(self):
        """A pod with only kubelet log events appears in search results."""
        pods = self.query.search_pods('2026-01-01T00:00:00Z', '2026-01-01T23:59:59Z')
        uids = {pod['uid'] for pod in pods}
        self.assertTrue(any(uid.startswith('log-') for uid in uids))
        log_pod = next(pod for pod in pods if pod['name'] == 'log-only-pod')
        self.assertEqual(log_pod['namespace'], 'ns-logs')
        self.assertEqual(log_pod['first_event'], '2026-01-01T01:00:00Z')
        self.assertEqual(log_pod['last_event'], '2026-01-01T01:00:00Z')

    def test_search_includes_pod_node(self):
        """Search results include the node where the pod was scheduled."""
        pods = self.query.search_pods('2026-01-01T00:00:00Z', '2026-01-01T23:59:59Z')
        by_name = {pod['name']: pod for pod in pods}
        self.assertEqual(by_name['log-only-pod']['node'], 'node-a')
        self.assertEqual(by_name['events-pod']['node'], 'node-b')
        self.assertEqual(by_name['mixed-pod']['node'], 'node-c')

    def test_search_includes_events_and_uid_matched_log_pods(self):
        """Pods from K8s events and UID-matched log events still appear."""
        pods = self.query.search_pods('2026-01-01T00:00:00Z', '2026-01-01T23:59:59Z')
        by_name = {pod['name']: pod for pod in pods}
        self.assertIn('events-pod', by_name)
        self.assertIn('mixed-pod', by_name)

    def test_search_merges_first_last_across_sources(self):
        """First/last event times span K8s events and log events."""
        pods = self.query.search_pods('2026-01-01T00:00:00Z', '2026-01-01T23:59:59Z')
        mixed = next(pod for pod in pods if pod['name'] == 'mixed-pod')
        self.assertEqual(mixed['first_event'], '2026-01-01T03:00:00Z')
        self.assertEqual(mixed['last_event'], '2026-01-01T03:30:00Z')

    def test_search_excludes_pods_outside_window(self):
        """Pods with no events inside the window are not returned."""
        pods = self.query.search_pods('2026-01-01T00:00:00Z', '2026-01-01T23:59:59Z')
        self.assertNotIn('early-pod', {pod['name'] for pod in pods})

    def test_list_with_time_window_includes_log_only_pods(self):
        """--list with a time window covers log-only pods too."""
        pods = self.query.list_pods('2026-01-01T00:00:00Z', '2026-01-01T23:59:59Z')
        names = {pod['name'] for pod in pods}
        self.assertIn('log-only-pod', names)
        self.assertIn('events-pod', names)
        self.assertIn('mixed-pod', names)
        self.assertNotIn('early-pod', names)

    def test_list_with_time_window_and_namespace_filter(self):
        """Namespace filtering combined with a time window stays correct."""
        pods = self.query.list_pods(
            '2026-01-01T00:00:00Z', '2026-01-01T23:59:59Z', namespace='ns-logs'
        )
        self.assertEqual([pod['name'] for pod in pods], ['log-only-pod'])

    def test_list_with_start_bound_only(self):
        """A single --time-start bound still filters correctly."""
        pods = self.query.list_pods(time_start='2026-01-01T02:30:00Z')
        names = {pod['name'] for pod in pods}
        self.assertEqual(names, {'mixed-pod'})

    def test_list_without_time_window_unchanged(self):
        """Without a time window, all pods are listed regardless of source."""
        pods = self.query.list_pods()
        self.assertEqual(len(pods), 4)


if __name__ == '__main__':
    unittest.main()
