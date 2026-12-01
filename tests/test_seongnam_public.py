import unittest
from datetime import date
from unittest.mock import Mock, patch

import requests

import crawl_seongnam_public as public


def timetable(*rows):
    return (
        '<table><thead><tr><th>선택</th><th>회차</th><th>시간</th><th>예약자</th></tr></thead><tbody>'
        + ''.join(rows)
        + '</tbody></table>'
    )


AVAILABLE = '<tr><td><input name="rbTime" value="opaque"></td><td>1</td><td>08:00 ~ 10:00</td><td></td></tr>'
RESERVED = '<tr><td></td><td>1</td><td>08:00 ~ 10:00</td><td>예약됨</td></tr>'
DISABLED = '<tr><td><input name="rbTime" value="opaque" disabled></td><td>1</td><td>08:00 ~ 10:00</td><td></td></tr>'


def response(html, status=200):
    result = Mock(status_code=status, text=html, url='https://res.isdc.co.kr/getTimeTableByDate.do')
    if status != 200:
        result.raise_for_status.side_effect = requests.HTTPError('HTTP failure')
    return result


class SeongnamPublicTests(unittest.TestCase):
    def setUp(self):
        self.session = Mock()
        self.factory = patch.object(public.requests, 'Session', return_value=self.session).start()
        self.addCleanup(patch.stopall)
        patch.object(public.time, 'sleep').start()
        self.inventory = {'seongnam:FAC100': {'title': '야탑 2번 코트', 'location': '성남', 'metadata_checked_at': 'old'}}
        self.start = date(2026, 12, 1)

    def crawl(self, **kwargs):
        return public.crawl_public(self.inventory, start_date=self.start, **kwargs)

    def test_public_collection_uses_only_get_and_preserves_seed_metadata(self):
        self.session.get.return_value = response(timetable(AVAILABLE))

        result = self.crawl(days_ahead=0)

        self.assertFalse(result['partial_failure'])
        self.assertEqual({'FAC100'}, set(result['facilities']))
        meta = result['facilities']['FAC100']
        self.assertTrue(meta['_preserve_facility_metadata'])
        self.assertEqual('old', meta['metadata_checked_at'])
        self.assertEqual(['20261201'], meta['_checked_dates'])
        self.assertEqual([], meta['_failed_dates'])
        self.assertEqual('available', meta['_availability_status_by_date']['20261201'])
        self.assertEqual('08:00 ~ 10:00', result['availability']['FAC100']['20261201'][0]['timeContent'])
        args, kwargs = self.session.get.call_args
        self.assertTrue(args[0].endswith('/getTimeTableByDate.do'))
        self.assertEqual({'facId': 'FAC100', 'resdate': '2026-12-1'}, kwargs['params'])
        self.assertGreaterEqual(kwargs['timeout'], 8)
        self.session.post.assert_not_called()
        self.session.close.assert_called_once()
        self.assertEqual('old', self.inventory['seongnam:FAC100']['metadata_checked_at'])
        self.assertNotIn('_checked_dates', self.inventory['seongnam:FAC100'])

    def test_empty_or_invalid_inventory_fails_before_network(self):
        for inventory in ({}, {'FAC1': {'title': ''}}, {'other:FAC1': {'title': 'court'}}, {'FAC1': None}):
            with self.subTest(inventory=inventory):
                result = public.crawl_public(inventory, start_date=self.start, days_ahead=0)
                self.assertTrue(result['partial_failure'])
                self.assertEqual({}, result['facilities'])
                self.assertEqual({}, result['availability'])
        self.factory.assert_not_called()

    def test_all_reserved_or_disabled_valid_rows_are_confirmed_empty(self):
        for row in (RESERVED, DISABLED):
            with self.subTest(row=row):
                self.session.get.return_value = response(timetable(row))
                result = self.crawl(days_ahead=0)
                self.assertFalse(result['partial_failure'])
                self.assertEqual([], result['availability']['FAC100']['20261201'])
                self.assertEqual('confirmed_empty', result['facilities']['FAC100']['_availability_status_by_date']['20261201'])

    def test_unknown_html_empty_shell_and_invalid_times_remain_failed(self):
        invalid = (
            '<html><input name="web_id"><input type="password"></html>',
            '<html><script>location.replace("/auto_detect.do")</script></html>',
            timetable('<tr><td colspan="4">조회된 내용이 없습니다.</td></tr>'),
            timetable('<tr><td></td><td>1</td><td>99:00 ~ 99:30</td><td></td></tr>'),
        )
        for html in invalid:
            with self.subTest(html=html):
                self.session.get.return_value = response(html)
                result = self.crawl(days_ahead=0)
                self.assertTrue(result['partial_failure'])
                self.assertEqual({}, result['availability']['FAC100'])
                self.assertEqual([], result['facilities']['FAC100']['_checked_dates'])
                self.assertEqual(['20261201'], result['facilities']['FAC100']['_failed_dates'])

    def test_one_failed_date_preserves_successful_sibling_dates(self):
        self.session.get.side_effect = [response(timetable(AVAILABLE)), requests.Timeout(), requests.Timeout()]

        result = self.crawl(days_ahead=1)

        self.assertFalse(result['partial_failure'])
        self.assertEqual({'20261201'}, set(result['availability']['FAC100']))
        self.assertEqual(['20261201'], result['facilities']['FAC100']['_checked_dates'])
        self.assertEqual(['20261202'], result['facilities']['FAC100']['_failed_dates'])
        self.assertEqual(1, result['collector_diagnostics']['failed_dates'])
        self.assertEqual(1, result['collector_diagnostics']['verified_dates'])
        self.assertEqual(3, self.session.get.call_count)

    def test_http_failure_is_retried_once_and_never_confirmed_empty(self):
        self.session.get.return_value = response('failure', status=500)

        result = self.crawl(days_ahead=0)

        self.assertTrue(result['partial_failure'])
        self.assertTrue(result['error_type'])
        self.assertEqual(2, self.session.get.call_count)
        self.assertEqual(1, result['collector_diagnostics']['retries'])
        self.assertEqual({}, result['availability']['FAC100'])

    def test_successful_retry_does_not_mark_the_date_failed(self):
        self.session.get.side_effect = [requests.Timeout(), response(timetable(AVAILABLE))]

        result = self.crawl(days_ahead=0)

        self.assertFalse(result['partial_failure'])
        self.assertEqual([], result['facilities']['FAC100']['_failed_dates'])
        self.assertEqual(1, result['collector_diagnostics']['verified_dates'])
        self.assertEqual(1, result['collector_diagnostics']['retries'])

    def test_default_today_is_read_once_in_kst(self):
        self.session.get.return_value = response(timetable(AVAILABLE))
        with patch.object(public, 'datetime') as clock:
            clock.now.return_value.date.return_value = date(2026, 12, 2)
            public.crawl_public(self.inventory, days_ahead=1)
        clock.now.assert_called_once_with(public.KST)
        self.assertEqual(['2026-12-2', '2026-12-3'], [call.kwargs['params']['resdate'] for call in self.session.get.call_args_list])

    def test_same_day_product_future_dates_are_not_open_without_get(self):
        self.inventory['seongnam:FAC100']['title'] = '탄천 당일예약 1번 코트(평일)'
        self.session.get.return_value = response(timetable(AVAILABLE))

        result = self.crawl(days_ahead=2)

        self.assertEqual(1, self.session.get.call_count)
        self.assertEqual([], result['availability']['FAC100']['20261202'])
        self.assertEqual([], result['availability']['FAC100']['20261203'])
        self.assertEqual('not_open', result['facilities']['FAC100']['_availability_status_by_date']['20261202'])
        self.assertEqual(['20261201', '20261202', '20261203'], result['facilities']['FAC100']['_checked_dates'])

    def test_weekday_and_holiday_labels_do_not_skip_source_queries(self):
        self.inventory['seongnam:FAC100']['title'] = '탄천 토요일,공휴일 코트'
        self.session.get.return_value = response(timetable(AVAILABLE))

        result = self.crawl(days_ahead=0)

        self.session.get.assert_called_once()
        self.assertEqual(1, len(result['availability']['FAC100']['20261201']))

    def test_default_window_is_three_days_and_maximum_is_46_days(self):
        self.session.get.return_value = response(timetable(AVAILABLE))
        with patch.dict('os.environ', {'SEONGNAM_DAYS_AHEAD': ''}):
            self.crawl()
        self.assertEqual(3, self.session.get.call_count)
        self.session.get.reset_mock()
        self.crawl(days_ahead=1000)
        self.assertEqual(46, self.session.get.call_count)


if __name__ == '__main__':
    unittest.main()
