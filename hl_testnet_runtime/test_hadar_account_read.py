"""Read-only account startup, isolated from every live exchange and journal."""
import io
import json
import unittest
from contextlib import redirect_stdout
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
            self.assertNotIn(ADDRESS, out.getvalue())
        self.assertEqual(self.info.read.call_count + self.public.read.call_count, 7)
