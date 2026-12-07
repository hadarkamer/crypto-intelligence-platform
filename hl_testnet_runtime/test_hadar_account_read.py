"""Read-only account startup, isolated from every live exchange and journal."""
import io
import json
import unittest
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest.mock import Mock, patch
from wsgiref.util import setup_testing_defaults

from . import hadar_account_read as read

ADDRESS = '0x' + 'a' * 40
NOW = 1796670000000


class HadarReadOnlyTests(unittest.TestCase):
    def setUp(self):
        self.info, self.public = Mock(), Mock()
        self.responses = {
            'userRole': {'role': 'user'},
            'userAbstraction': 'unifiedAccount',
            'clearinghouseState': {
                'marginSummary': dict(accountValue='97', totalRawUsd='101',
                                      totalMarginUsed='10', totalNtlPos='40'),
                'withdrawable': '90',
                'assetPositions': [dict(position=dict(coin='SOL', szi='-2'))],
            },
            'spotClearinghouseState': {'balances': [dict(coin='USDC', token=0, total='100', hold='7')]},
            'frontendOpenOrders': [dict(oid=1, coin='XRP')],
            'userFillsByTime': [dict(oid=2, time=NOW - 1)],
        }
        self.info.read.side_effect = lambda kind, **_kw: self.responses[kind]
        self.public.read.side_effect = lambda kind, *_args, **_kw: self.responses[kind]

    def test_snapshot_keeps_balance_sources_separate_and_shows_inventory(self):
        result = read.observe(ADDRESS, info=self.info, public=self.public, now_ms=NOW)
        self.assertEqual(result['position_symbols'], ['SOL'])
        self.assertEqual(result['open_order_symbols'], ['XRP'])
        self.assertEqual(result['fills_in_last_24h'], 1)
        self.assertEqual(result['perp']['margin_used_usd'], '10')
        self.assertEqual(result['spot_usdc_unheld'], '93')
        self.public.read.assert_called_with('userFillsByTime', ADDRESS,
                                            start=NOW - read.DAY_MS, end=NOW)
        self.assertNotIn(ADDRESS, json.dumps(result))

    def test_invalid_address_and_non_user_stop_before_inventory(self):
        with self.assertRaisesRegex(ValueError, 'PUBLIC_ADDRESS_REQUIRED'):
            read.observe('invalid', info=self.info, public=self.public, now_ms=NOW)
        self.info.read.assert_not_called()
        self.responses['userRole'] = {'role': 'agent'}
        with self.assertRaisesRegex(ValueError, 'HYPERLIQUID_USER_ACCOUNT_REQUIRED'):
            read.observe(ADDRESS, info=self.info, public=self.public, now_ms=NOW)
        self.public.read.assert_not_called()

    def test_mode_drift_and_duplicate_open_orders_reject_snapshot(self):
        baseline = self.info.read.side_effect
        modes = iter(('unifiedAccount', 'disabled'))
        self.info.read.side_effect = lambda kind, **kw: (
            next(modes) if kind == 'userAbstraction' else baseline(kind, **kw))
        with self.assertRaisesRegex(ValueError, 'ACCOUNT_MODE_CHANGED_DURING_READ'):
            read.observe(ADDRESS, info=self.info, public=self.public, now_ms=NOW)
        self.info.read.side_effect = baseline
        self.responses['frontendOpenOrders'] *= 2
        with self.assertRaisesRegex(ValueError, 'INVALID_OPEN_ORDER_RESPONSE'):
            read.observe(ADDRESS, info=self.info, public=self.public, now_ms=NOW)

    def test_wsgi_reports_status_and_has_no_intake_or_remote_read(self):
        with patch.object(read, '_status', 'WAITING_FOR_ACCOUNT'), patch.object(read, 'observe') as observe:
            for method, path, want in (
                    ('GET', '/healthz', '200'), ('HEAD', '/healthz', '200'),
                    ('POST', '/healthz', '404'), ('POST', '/internal/testnet-experimental-plans/v1', '404'),
                    ('POST', '/exchange', '404')):
                environ = {}
                setup_testing_defaults(environ)
                environ.update(REQUEST_METHOD=method, PATH_INFO=path)
                response = Mock()
                body = b''.join(read.application(environ, response))
                self.assertTrue(response.call_args.args[0].startswith(want))
                if method == 'GET':
                    self.assertIs(json.loads(body)['execution_enabled'], False)
                    self.assertEqual(json.loads(body)['verified_sections'], [])
                    self.assertNotIn(ADDRESS.encode(), body)
            observe.assert_not_called()

    def test_startup_never_reads_from_yoav_or_with_execution_environment(self):
        with patch.object(read, 'observe') as observe, patch.object(read, '_status', 'WAITING_FOR_ACCOUNT'):
            read._startup({})
            for extras in ({'RENDER_SERVICE_ID': read.YOAV_SERVICE},
                           {'HL_TESTNET_SHORT_AGENT_KEY': 'not-used'},
                           {'HL_TESTNET_DATABASE_URL': 'not-used'}):
                read._startup({read.ADDRESS_ENV: ADDRESS, **extras})
                self.assertEqual(read._status, 'READ_ONLY_SERVICE_CONFIGURATION_REQUIRED')
            observe.assert_not_called()

    def test_configured_startup_uses_public_snapshot_once(self):
        with (patch.object(read.checks, 'InfoReader', return_value=self.info),
              patch.object(read, 'PublicReader', return_value=self.public),
              patch.object(read, '_status', 'WAITING_FOR_ACCOUNT'),
              patch.object(read.time, 'time_ns', return_value=NOW * 1000000),
              redirect_stdout(io.StringIO()) as out):
            read._startup({read.ADDRESS_ENV: ADDRESS})
            self.assertEqual(read._status, 'ACCOUNT_OBSERVED')
            self.assertEqual(json.loads(out.getvalue()),
                             {'hadar_account_read_status': 'ACCOUNT_OBSERVED'})
            health = json.loads(b''.join(read.application(
                dict(REQUEST_METHOD='GET', PATH_INFO='/healthz'), Mock())))
            self.assertEqual(health['verified_sections'], list(read.VERIFIED_SECTIONS))
            self.assertNotIn('spot_usdc_total', health)
        self.assertEqual(self.info.read.call_count + self.public.read.call_count, 7)

    def test_transport_http_status_is_logged_without_the_request_or_response(self):
        for failed_stage in ('spotClearinghouseState', 'userFillsByTime'):
            with self.subTest(stage=failed_stage):
                connection = Mock()
                def response():
                    method, path, raw, _ = connection.request.call_args.args
                    self.assertEqual((method, path), ('POST', '/info'))
                    stage = json.loads(raw)['type']
                    if stage == failed_stage:
                        return SimpleNamespace(status=429, getheader=lambda _: '121', read=Mock(
                            side_effect=AssertionError('Do not read rejected response body')))
                    return SimpleNamespace(status=200,
                        read=lambda _: json.dumps(self.responses[stage]).encode())
                connection.getresponse.side_effect = response
                with (patch.object(read.checks.http.client, 'HTTPSConnection', return_value=connection),
                      patch.dict(read.os.environ, {}, clear=True),
                      patch.object(read, '_status', 'WAITING_FOR_ACCOUNT'),
                      patch.object(read.time, 'time_ns', return_value=NOW * 1000000),
                      redirect_stdout(io.StringIO()) as out):
                    read._startup({read.ADDRESS_ENV: ADDRESS})
                detail, _ = [json.loads(line) for line in out.getvalue().splitlines()]
                self.assertEqual(detail['hadar_account_read_failure'], dict(
                    stage=failed_stage, http_status=429,
                    error_type='Blocked' if failed_stage == 'spotClearinghouseState' else 'SyncError'))
                self.assertNotIn(ADDRESS, out.getvalue())

    def test_network_cause_is_logged_by_type_only(self):
        with redirect_stdout(io.StringIO()) as out:
            with self.assertRaises(ValueError):
                with read._read_stage('frontendOpenOrders', read._log_read_failure):
                    try:
                        raise TimeoutError(ADDRESS)
                    except TimeoutError:
                        raise ValueError('private detail ' + ADDRESS) from None
        self.assertEqual(json.loads(out.getvalue())['hadar_account_read_failure'], dict(
            stage='frontendOpenOrders', error_type='ValueError', cause_type='TimeoutError'))

    def test_rate_limited_startup_waits_then_reads_a_complete_fresh_snapshot(self):
        self.responses['userFillsByTime'] = []
        retryable = read.checks.Blocked('READ_UNAVAILABLE')
        retryable.http_status = 429
        retryable.retry_after = '75'
        baseline = self.info.read.side_effect
        def read_info(kind, **kwargs):
            if self.info.read.call_count == 1:
                raise retryable
            return baseline(kind, **kwargs)
        self.info.read.side_effect = read_info
        later = NOW + 75_000
        with (patch.object(read.checks, 'InfoReader', return_value=self.info),
              patch.object(read, 'PublicReader', return_value=self.public),
              patch.object(read, '_status', 'WAITING_FOR_ACCOUNT'),
              patch.object(read.time, 'time_ns', side_effect=(NOW * 1000000, later * 1000000)),
              patch.object(read.time, 'sleep') as sleep,
              redirect_stdout(io.StringIO()) as out):
            read._startup({read.ADDRESS_ENV: ADDRESS})
            self.assertEqual(read._status, 'ACCOUNT_OBSERVED')
        sleep.assert_called_once_with(75)
        self.public.read.assert_called_with('userFillsByTime', ADDRESS,
                                            start=later - read.DAY_MS, end=later)
        self.assertEqual(self.info.read.call_count + self.public.read.call_count, 8)
        self.assertNotIn(ADDRESS, out.getvalue())
        self.assertEqual(json.loads(out.getvalue().splitlines()[-1]),
                         {'hadar_account_read_status': 'ACCOUNT_OBSERVED'})

    def test_repeated_rate_limit_stays_read_only_and_does_not_retry_forever(self):
        retryable = read.checks.Blocked('READ_UNAVAILABLE')
        retryable.http_status = 429
        self.info.read.side_effect = retryable
        with (patch.object(read.checks, 'InfoReader', return_value=self.info),
              patch.object(read, 'PublicReader', return_value=self.public),
              patch.object(read, '_status', 'WAITING_FOR_ACCOUNT'),
              patch.object(read.time, 'sleep') as sleep,
              redirect_stdout(io.StringIO()) as out):
            read._startup({read.ADDRESS_ENV: ADDRESS})
            self.assertEqual(read._status, 'READ_UNAVAILABLE')
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(self.info.read.call_count, 3)
        self.public.read.assert_not_called()
        self.assertNotIn(ADDRESS, out.getvalue())
