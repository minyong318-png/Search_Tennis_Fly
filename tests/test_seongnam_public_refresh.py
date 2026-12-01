import os
import sys
import unittest
import re
import sqlite3
from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import refresh_and_notify as refresh


class SeongnamPublicRefreshTests(unittest.TestCase):
    def test_schema_backfill_preserves_failed_unknown_units_and_their_last_check(self):
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.execute("attach database ':memory:' as public")
        db.execute('create table public.availability_cache (facility_id text, slots_json text, '
                   'query_status text, availability_status text, checked_at text, updated_at text)')
        db.executemany('insert into public.availability_cache values (?, ?, ?, ?, ?, ?)', [
            ('failed-empty', '[]', 'failed', 'unknown', None, 'failed-time'),
            ('failed-old-slots', '[1]', 'failed', 'unknown', 'last-success', 'failed-time'),
            ('legacy-empty', '[]', 'success', 'unknown', None, 'old-success'),
            ('legacy-slots', '[1]', 'success', 'unknown', None, 'old-success'),
        ])
        sql = re.search(r'update public\.availability_cache\s+set checked_at[\s\S]+?;',
                        refresh.SCHEMA_SQL, re.I).group()
        db.execute(sql.replace('jsonb_typeof', 'json_type').replace('jsonb_array_length', 'json_array_length'))
        self.assertEqual([
            ('failed-empty', 'unknown', None),
            ('failed-old-slots', 'unknown', 'last-success'),
            ('legacy-empty', 'confirmed_empty', 'old-success'),
            ('legacy-slots', 'available', 'old-success'),
        ], db.execute('select facility_id,availability_status,checked_at from public.availability_cache order by facility_id').fetchall())

    def test_failed_public_provider_reaches_real_crawl_guard_without_cache_writes(self):
        for payload in (
            {'facilities': {}, 'availability': {}, 'partial_failure': True},
            {'facilities': {'FAC100': {'title': '야탑', '_failed_dates': ['20261202']}},
             'availability': {'FAC100': {}}, 'partial_failure': True},
        ):
            with self.subTest(payload=payload), ExitStack() as stack:
                conn = MagicMock()
                conn.cursor.return_value.__enter__.return_value.fetchall.return_value = [
                    ('seongnam:FAC100', '야탑', '성남시')]
                connect = stack.enter_context(patch.object(refresh.psycopg, 'connect'))
                connect.return_value.__enter__.return_value = conn
                stack.enter_context(patch.dict(sys.modules, {'crawl_seongnam_public': SimpleNamespace(
                    crawl_public=MagicMock(return_value=payload))}))
                stack.enter_context(patch.dict(os.environ, {'RUN_TARGET': 'seongnam',
                    'SEONGNAM_COLLECTOR_MODE': 'public_http', 'DATABASE_URL': 'unused',
                    'VAPID_PRIVATE_KEY': 'unused', 'VAPID_SUBJECT': 'unused'}))
                stack.enter_context(patch.object(refresh, 'set_crawl_exit_node'))
                for name in ('ensure_extra_schema', 'purge_blocked_frontend_prefixes', 'cleanup_tracking_tables',
                             'cleanup_expired_alarms', 'delete_expired_availability_cache',
                             'clear_availability_cache_for_target', 'upsert_facilities_for_frontend',
                             'upsert_availability_cache_for_frontend'):
                    stack.enter_context(patch.object(refresh, name, return_value=0))
                stack.enter_context(patch.object(refresh, 'load_alarms', return_value=[]))
                with self.assertRaisesRegex(RuntimeError, 'Seongnam crawl incomplete'):
                    refresh.main()
                self.assertEqual(1, connect.call_count)  # read-only seed connection only
                conn.commit.assert_not_called()

    def test_public_mode_reads_existing_inventory_then_closes_connection_before_gets(self):
        conn = MagicMock()
        conn.cursor.return_value.__enter__.return_value.fetchall.return_value = [
            ('seongnam:FAC100', '야탑 2번 코트', '성남시')
        ]
        context = MagicMock()
        context.__enter__.return_value = conn
        def collect(seed):
            context.__exit__.assert_called_once()
            self.assertEqual({'FAC100': {'title': '야탑 2번 코트', 'location': '성남시'}}, seed)
            return {'facilities': seed, 'availability': {'FAC100': {'20261202': []}}}
        provider = SimpleNamespace(crawl_public=MagicMock(side_effect=collect))
        with patch.dict(os.environ, {'RUN_TARGET': 'seongnam', 'SEONGNAM_COLLECTOR_MODE': 'public_http',
                                     'DATABASE_URL': 'unused'}), patch.dict(sys.modules, {'crawl_seongnam_public': provider}), patch.object(
            refresh.psycopg, 'connect', return_value=context
        ) as connect, patch.object(refresh, 'set_crawl_exit_node'), patch.object(
            refresh.crawl_seongnam, 'crawl_seongnam', return_value={}
        ) as android:
            facilities, availability = refresh.crawl_all()
        provider.crawl_public.assert_called_once()
        android.assert_not_called()
        self.assertIn('seongnam:FAC100', facilities)
        self.assertEqual({'20261202': []}, availability['seongnam:FAC100'])
        self.assertIn('default_transaction_read_only=on', connect.call_args.kwargs['options'])

    def test_seeded_metadata_is_not_overwritten_by_time_only_queries(self):
        conn = MagicMock()
        refresh.upsert_facilities_for_frontend(conn, {
            'seongnam:FAC100': {'title': 'historical title', '_preserve_facility_metadata': True},
            'yongin:1': {'title': 'fresh metadata'},
        }, commit=False)
        rows = conn.cursor.return_value.__enter__.return_value.executemany.call_args.args[1]
        self.assertEqual(['yongin:1'], [row[0] for row in rows])

    def run_main(self, facilities, availability, *, failed_prefixes=()):
        stack = ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(patch.dict(os.environ, {
            'RUN_TARGET': 'seongnam', 'SEONGNAM_COLLECTOR_MODE': 'public_http',
            'DATABASE_URL': 'unused', 'VAPID_PRIVATE_KEY': 'unused', 'VAPID_SUBJECT': 'unused',
        }))
        stack.enter_context(patch.object(refresh, 'crawl_all', return_value=(facilities, availability)))
        stack.enter_context(patch.object(refresh, 'LAST_FAILED_PREFIXES', set(failed_prefixes)))
        conn = MagicMock()
        connect = stack.enter_context(patch.object(refresh.psycopg, 'connect'))
        connect.return_value.__enter__.return_value = conn
        for name in ('ensure_extra_schema', 'purge_blocked_frontend_prefixes', 'cleanup_tracking_tables',
                     'cleanup_expired_alarms', 'delete_expired_availability_cache',
                     'clear_availability_cache_for_target', 'upsert_facilities_for_frontend',
                     'upsert_availability_cache_for_frontend'):
            stack.enter_context(patch.object(refresh, name, return_value=0))
        alarms = stack.enter_context(patch.object(refresh, 'load_alarms', return_value=[]))
        return conn, connect, alarms

    def test_no_verified_source_stops_before_cache_transaction(self):
        _, connect, _ = self.run_main({}, {}, failed_prefixes=('seongnam:',))
        with self.assertRaisesRegex(RuntimeError, 'Seongnam crawl incomplete'):
            refresh.main()
        connect.assert_not_called()

    def test_failed_dates_leave_run_red_after_healthy_cache_commit_and_before_alarms(self):
        facilities = {'seongnam:FAC100': {'title': '야탑', '_failed_dates': ['20261203']}}
        conn, _, alarms = self.run_main(facilities, {'seongnam:FAC100': {'20261202': []}})
        with self.assertRaisesRegex(RuntimeError, 'verified dates saved'):
            refresh.main()
        conn.commit.assert_called_once()
        conn.rollback.assert_not_called()
        alarms.assert_not_called()

    def test_public_cache_save_failure_rolls_back_and_fails_without_alarms(self):
        conn, _, alarms = self.run_main({'seongnam:FAC100': {'title': '야탑'}},
                                        {'seongnam:FAC100': {'20261202': []}})
        with patch.object(refresh, 'upsert_availability_cache_for_frontend', side_effect=RuntimeError('test save error')):
            with self.assertRaisesRegex(RuntimeError, 'Seongnam cache save failed'):
                refresh.main()
        conn.rollback.assert_called_once()
        conn.commit.assert_not_called()
        alarms.assert_not_called()


if __name__ == '__main__':
    unittest.main()
