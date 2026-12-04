"""Tests for --pod timeline CSV output."""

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

from pod_lifecycle_tracker import OutputFormatter, PodLifecycleDB, PodLifecycleQuery


class PodTimelineCsvTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        db_path = Path(self._tmp.name) / 'lifecycle.db'
        self.db = PodLifecycleDB(str(db_path))
        self.query = PodLifecycleQuery(self.db)

        self.db.ensure_pod_exists('uid-1', 'ns-1', 'pod-1', 'node-a')
        self.db.insert_event(
            'uid-1', 'ns-1', 'pod-1', '2026-01-01T02:00:00Z',
            'Scheduled', 'Successfully assigned ns-1/pod-1 to node-a',
            source_component='default-scheduler'
        )
        self.db.insert_log_event(
            '2026-01-01T01:00:00Z', 'uid-1', 'pod-1', 'ns-1',
            'node-a', 'kubelet', 'INFO', 'SyncLoop ADD "ns-1/pod-1"', 'source'
        )
        self.db.insert_log_event(
            '2026-01-01T03:00:00Z', 'uid-1', 'pod-1', 'ns-1',
            'node-a', 'kubelet', 'INFO', 'SyncLoop (PLEG): event for pod', 'source'
        )
        self.db.commit()

        self.lifecycle = self.query.get_pod_lifecycle(pod_uid='uid-1')

    def tearDown(self):
        self.db.close()
        self._tmp.cleanup()

    def test_csv_has_expected_header(self):
        """The CSV starts with the timeline column names."""
        csv_output = OutputFormatter.format_timeline_csv(self.lifecycle)
        self.assertTrue(csv_output.startswith('time,source,type,message\r\n'))

    def test_csv_merges_and_sorts_event_sources(self):
        """K8s events and log events appear in one time-sorted CSV."""
        import csv as csv_module
        csv_output = OutputFormatter.format_timeline_csv(self.lifecycle)
        rows = list(csv_module.reader(csv_output.splitlines()))
        self.assertEqual(rows[0], ['time', 'source', 'type', 'message'])
        self.assertEqual(len(rows), 4)
        self.assertEqual(
            rows[1],
            ['2026-01-01T01:00:00Z', 'kubelet', 'INFO',
             'SyncLoop ADD "ns-1/pod-1"']
        )
        self.assertEqual(
            rows[2],
            ['2026-01-01T02:00:00Z', 'K8s Event', 'Scheduled',
             'Successfully assigned ns-1/pod-1 to node-a']
        )
        self.assertEqual(
            rows[3],
            ['2026-01-01T03:00:00Z', 'kubelet', 'INFO',
             'SyncLoop (PLEG): event for pod']
        )

    def test_csv_keeps_full_messages(self):
        """CSV messages are not truncated like the text timeline."""
        long_message = 'x' * 300
        lifecycle = dict(self.lifecycle)
        lifecycle['log_events'] = [{
            'timestamp': '2026-01-01T04:00:00Z',
            'log_source': 'kubelet',
            'log_level': 'INFO',
            'message': long_message
        }]
        csv_output = OutputFormatter.format_timeline_csv(lifecycle)
        self.assertIn(long_message, csv_output)


if __name__ == '__main__':
    unittest.main()
