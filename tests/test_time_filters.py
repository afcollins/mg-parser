"""Tests for --time-start/--time-end format normalization and bounds."""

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

from pod_lifecycle_tracker import (
    PodLifecycleDB, PodLifecycleQuery, normalize_time_filter
)


class NormalizeTimeFilterTests(unittest.TestCase):
    def test_space_separator_start_has_no_trailing_z(self):
        """Start bounds compare with >=, so sub-second events in the
        boundary second sort after the bound."""
        self.assertEqual(
            normalize_time_filter('2026-12-01 10:13:20'),
            '2026-12-01T10:13:20'
        )

    def test_space_separator_end_gets_trailing_z(self):
        """End bounds compare with <=, so the whole boundary second is
        included."""
        self.assertEqual(
            normalize_time_filter('2026-12-01 10:13:20', is_end=True),
            '2026-12-01T10:13:20Z'
        )

    def test_iso_forms_normalize_identically(self):
        """'T' separator and optional 'Z' produce the same bounds."""
        for form in ('2026-12-01T10:13:20', '2026-12-01T10:13:20Z',
                     '2026-12-01T10:13:20z'):
            self.assertEqual(normalize_time_filter(form),
                             '2026-12-01T10:13:20')
            self.assertEqual(normalize_time_filter(form, is_end=True),
                             '2026-12-01T10:13:20Z')

    def test_fractional_seconds_are_preserved_verbatim(self):
        """User-provided precision is kept instead of zero-padded."""
        self.assertEqual(
            normalize_time_filter('2026-12-01 10:13:20.5'),
            '2026-12-01T10:13:20.5'
        )
        self.assertEqual(
            normalize_time_filter('2026-12-01 10:13:20.5', is_end=True),
            '2026-12-01T10:13:20.5Z'
        )

    def test_bare_date_start_is_start_of_day(self):
        self.assertEqual(normalize_time_filter('2026-12-01'),
                         '2026-12-01T00:00:00')

    def test_bare_date_end_covers_whole_day(self):
        self.assertEqual(normalize_time_filter('2026-12-01', is_end=True),
                         '2026-12-01T23:59:59Z')

    def test_invalid_formats_raise(self):
        for bad in ('not a time', '2026-12-01 10:13:20+02:00',
                    '2026-13-01 10:13:20', '2026-12-01 10:13:99', '',
                    '2026-12-01  10:13:20'):
            with self.assertRaises(ValueError):
                normalize_time_filter(bad)


class TimeWindowBoundTests(unittest.TestCase):
    """Query-level behavior with normalized bounds, as main() uses them."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        db_path = Path(self._tmp.name) / 'lifecycle.db'
        self.db = PodLifecycleDB(str(db_path))
        self.query = PodLifecycleQuery(self.db)

        # Events around the boundary second 2026-01-01T10:13:20.
        self._add_log_pod('in-start-second', '2026-01-01T10:13:20.500000Z')
        self._add_log_pod('just-before', '2026-01-01T10:13:19.900000Z')
        self._add_log_pod('in-end-second', '2026-01-01T10:13:20.999999Z')
        self._add_log_pod('just-after', '2026-01-01T10:13:21.000000Z')
        # Events for bare-date end coverage.
        self._add_log_pod('late-in-day', '2026-01-01T23:30:00.000000Z')
        self._add_log_pod('next-day', '2026-01-02T00:00:00.000000Z')
        self.db.commit()

    def _add_log_pod(self, name, timestamp):
        self.db.ensure_pod_exists_by_name('ns', name, 'node')
        self.db.insert_log_event(
            timestamp, None, name, 'ns', 'node', 'kubelet', 'INFO',
            'message', 'source'
        )

    def tearDown(self):
        self.db.close()
        self._tmp.cleanup()

    def _list(self, start, end):
        """list_pods with bounds normalized exactly like main() does."""
        start = normalize_time_filter(start) if start is not None else None
        end = normalize_time_filter(end, is_end=True) if end is not None else None
        return {pod['name'] for pod in self.query.list_pods(start, end)}

    def test_space_format_window_includes_both_boundary_seconds(self):
        """Fractional events within each boundary second are included."""
        names = self._list('2026-01-01 10:13:20', '2026-01-01 10:13:20')
        self.assertEqual(names, {'in-start-second', 'in-end-second'})

    def test_space_format_window_excludes_adjacent_seconds(self):
        names = self._list('2026-01-01 10:13:20', '2026-01-01 10:13:20')
        self.assertNotIn('just-before', names)
        self.assertNotIn('just-after', names)

    def test_bare_date_end_includes_whole_day(self):
        """A date-only end bound covers events later that day."""
        names = self._list('2026-01-01', '2026-01-01')
        self.assertIn('late-in-day', names)
        self.assertNotIn('next-day', names)

    def test_iso_format_matches_space_format_results(self):
        """The documented ISO form and the space form agree."""
        self.assertEqual(
            self._list('2026-01-01T10:13:20Z', '2026-01-01T10:13:20Z'),
            self._list('2026-01-01 10:13:20', '2026-01-01 10:13:20')
        )


if __name__ == '__main__':
    unittest.main()
