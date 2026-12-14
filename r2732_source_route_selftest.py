"""Exercise the R2732 route without connecting to any configured service."""
from contextlib import nullcontext
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import approved_alert_contract as contract
from approved_alert_fixtures import formula_alert
from approved_alert_outbox import ReadBatch
import experimental_execution_bridge as bridge
import experimental_execution_forwarder as forwarder
import experimental_execution_transport as transport
import selected_six_formula_signal as rules
import selected_six_formula_signal_selftest as fixtures
import selected_six_formula_source as selected_source
import selected_six_formula_store as selected_store
from xrp_r2732_experimental_store import key_for

SCOPE = 'a' * 64
LEGACY_SCOPE = 'general-watch:' + SCOPE
LEGACY_KEY = key_for(LEGACY_SCOPE)
ACTIVE_KEY = key_for('general-watch:' + 'b' * 64)


def liquidity_inverse():
    now = fixtures.AT + 70_000
    decision = rules.evaluate_xrp_liquidity_inverse(fixtures.make_inverse(), now)['decision']
    return selected_store.envelope(decision, dict(cycle_id='regression', episode_key='xrp', timeframe='3d'), now)


class R2732RouteTests(unittest.TestCase):
    def test_explicit_key_wakes_sender_without_replacing_shared_subscription(self):
        config = transport.Config('https://isolated.invalid' + transport.PATH,
            ('isolated.invalid',), 'c' * 64, datetime(2026, 1, 1, tzinfo=timezone.utc),
            transport.APPROVED_MODE, ACTIVE_KEY)
        worker = forwarder.Forwarder(forwarder.Configuration(config.validate(), (SCOPE,)))
        worker.source_committed(ACTIVE_KEY)
        self.assertTrue(worker.wake.is_set())
        worker.wake.clear()
        worker.source_committed(selected_store.key_for(LEGACY_SCOPE))
        self.assertTrue(worker.wake.is_set())
        worker.wake.clear()
        worker.source_committed(key_for('unapproved-subscription'))
        self.assertFalse(worker.wake.is_set())
        for invalid in (replace(config, r2732_source_key='a' * 64),
                        replace(config, mode=transport.MODE)):
            with self.assertRaisesRegex(transport.TransportError, 'TRANSPORT_R2732_SOURCE_KEY'):
                invalid.validate()

    def test_reader_limits_new_key_to_r2732_and_preserves_legacy_cancels_and_inverse(self):
        active = formula_alert('r2732')
        approved = contract.moment_ms(active['approved_at'])
        old = formula_alert('r2732', approved_ms=approved - 900_000)
        cancel = formula_alert('r2732', approved_ms=approved - 1_800_000)
        cancel.update(kind='CANCEL', source_state='CANCELED', cancel_reason='SOURCE_OBSERVATION_ENDED',
            source_as_of=active['approved_at'], source_sequence=approved * 10 + contract.RANK['CANCEL'])
        contract.validate(cancel)
        inverse = liquidity_inverse()
        other_key = selected_store.key_for(LEGACY_SCOPE)
        rows = {ACTIVE_KEY: [active, inverse], LEGACY_KEY: [old, cancel], other_key: [inverse]}
        env = {'EXPERIMENTAL_EXECUTION_BRIDGE_MODE': bridge.APPROVED_MODE,
               bridge.R2732_SOURCE_KEY_ENV: ACTIVE_KEY}

        def read(_conn, keys, *, isolate):
            self.assertTrue(isolate)
            batch = ReadBatch()
            batch.extend(rows.get(keys[0], []))
            return batch

        conn = SimpleNamespace()
        with patch.object(bridge, '_approved_connect', return_value=nullcontext(conn)), \
                patch('approved_alert_outbox.read', side_effect=read), \
                patch('approved_alert_outbox.acknowledge') as ack:
            records = bridge.read_approved([SCOPE], datetime(2026, 1, 1, tzinfo=timezone.utc), env=env)
            self.assertCountEqual(records, [active, inverse, cancel])
            bridge.acknowledge_approved([SCOPE], active, env=env)
            ack.assert_called_with(conn, [ACTIVE_KEY], active)
            bridge.acknowledge_approved([SCOPE], inverse, env=env)
            ack.assert_called_with(conn, bridge.approved_source_keys([SCOPE]), inverse)
            bridge.acknowledge_approved([SCOPE], cancel, env=env)
            self.assertIn(LEGACY_KEY, ack.call_args.args[1])


class ActiveWatchRouteTests(unittest.TestCase):
    def test_forwarder_evaluates_active_watch_scope_and_keeps_legacy_cancellation_scope(self):
        active_scope = 'b' * 64
        config = transport.Config('https://isolated.invalid' + transport.PATH,
            ('isolated.invalid',), 'c' * 64, datetime(2026, 1, 1, tzinfo=timezone.utc),
            mode=transport.APPROVED_MODE, r2732_source_key=ACTIVE_KEY, active_watch_scope=active_scope)
        worker = forwarder.Forwarder(forwarder.Configuration(config.validate(), (SCOPE, active_scope)))
        with patch('selected_six_formula_source.tick') as tick:
            worker.advance_selected_source()
            tick.assert_called_once_with(['general-watch:' + active_scope], cancellation_scopes=[LEGACY_SCOPE])
        for key in (selected_store.key_for('general-watch:' + active_scope), ACTIVE_KEY):
            worker.wake.clear()
            worker.source_committed(key)
            self.assertTrue(worker.wake.is_set())
        with self.assertRaisesRegex(transport.TransportError, 'TRANSPORT_ACTIVE_WATCH_SCOPE'):
            replace(config, active_watch_scope='short-suffix').validate()

    def test_watch_approval_and_ack_use_active_key_and_prior_cancel_still_passes(self):
        inverse = liquidity_inverse()
        legacy = dict(inverse, proof=dict(inverse['proof'], cycle_id='legacy'))
        legacy['occurrence_id'] = contract.occurrence_id(legacy)
        canceled = dict(legacy, kind='CANCEL', source_state='CANCELED', cancel_reason='SOURCE_OBSERVATION_ENDED')
        approved = contract.moment_ms(canceled['approved_at'])
        canceled.update(source_sequence=(approved + 1) * 10 + contract.RANK['CANCEL'],
                        source_as_of=contract.iso_ms(approved + 1))
        contract.validate(canceled)
        active_scope = 'b' * 64
        selected_key = selected_store.key_for('general-watch:' + active_scope)
        old_selected_key = selected_store.key_for(LEGACY_SCOPE)
        r2732 = formula_alert('r2732')
        rows = {selected_key: [inverse, r2732], old_selected_key: [legacy, canceled],
                ACTIVE_KEY: [r2732, legacy]}
        env = {'EXPERIMENTAL_EXECUTION_BRIDGE_MODE': bridge.APPROVED_MODE,
               bridge.R2732_SOURCE_KEY_ENV: ACTIVE_KEY, bridge.ACTIVE_WATCH_SCOPE_ENV: active_scope}

        def read(_conn, keys, *, isolate):
            self.assertTrue(isolate)
            batch = ReadBatch()
            batch.extend(rows.get(keys[0], ()))
            return batch

        conn = SimpleNamespace()
        with patch.object(bridge, '_approved_connect', return_value=nullcontext(conn)), \
                patch('approved_alert_outbox.read', side_effect=read), \
                patch('approved_alert_outbox.acknowledge') as ack:
            records = bridge.read_approved([SCOPE], datetime(2026, 1, 1, tzinfo=timezone.utc), env=env)
            self.assertCountEqual(records, [inverse, canceled, r2732])
            bridge.acknowledge_approved([SCOPE], inverse, env=env)
            ack.assert_called_with(conn, [selected_key], inverse)
            bridge.acknowledge_approved([SCOPE], canceled, env=env)
            self.assertIn(old_selected_key, ack.call_args.args[1])
            self.assertNotIn(ACTIVE_KEY, ack.call_args.args[1])


class LegacyWatchCancellationTests(unittest.TestCase):
    def test_quiet_scope_never_loads_saves_or_synchronizes_state(self):
        with patch.object(selected_store, 'pending_outbox_positions', return_value=set()), \
                patch.object(selected_store, 'load') as load, \
                patch.object(selected_store, 'save') as save, \
                patch.object(selected_store, 'synchronize') as sync:
            self.assertEqual(selected_source._advance_legacy_cancellations(None, LEGACY_SCOPE, fixtures.AT),
                             ((), False))
            for call in (load, save, sync):
                call.assert_not_called()

    def test_retained_xrp_only_synchronizes_when_its_original_entry_is_canceled(self):
        for cause in ('target', 'expiry'):
            with self.subTest(cause=cause):
                at = fixtures.AT + 70_000
                state = selected_store._initial(fixtures.AT - 1)
                d = rules.evaluate_xrp_liquidity_inverse(fixtures.make_inverse(), at)['decision']
                approval = selected_store.approve_state(state, d,
                    dict(cycle_id='legacy', episode_key='xrp', timeframe='3d'), at)['envelope']
                p = state['active'][0]
                with patch.object(selected_store, 'pending_outbox_positions', return_value={p['position_id']}), \
                        patch.object(selected_store, 'load', return_value=state), \
                        patch.object(selected_store, 'save') as save, \
                        patch.object(selected_store, 'synchronize', return_value=True) as sync:
                    pending, changed = selected_source._advance_legacy_cancellations(None, LEGACY_SCOPE, at)
                    self.assertEqual(pending, [p])
                    self.assertFalse(changed)
                    save.assert_not_called()
                    sync.assert_not_called()
                    now = p['pending_expires_ms'] if cause == 'expiry' else at
                    rows = () if cause == 'expiry' else [(at // 60_000 * 60_000, 100, 100, 80, 80)]
                    pending, changed = selected_source._advance_legacy_cancellations(
                        None, LEGACY_SCOPE, now, symbol='XRP', rows=rows)
                    self.assertEqual(pending, [])
                    self.assertTrue(changed)
                    save.assert_called_once_with(None, LEGACY_SCOPE, state)
                    sync.assert_called_once_with(None, LEGACY_SCOPE, state, now, cancellations_only=True)
                    canceled = state['intents'][0]['payload']
                    self.assertEqual(canceled['cancel_reason'], 'PENDING_ENTRY_EXPIRED' if cause == 'expiry'
                                     else 'ORIGINAL_TARGET_OBSERVED_CANCEL_REMAINDER')
                    for key in ('occurrence_id', 'expires_at'):
                        self.assertEqual(canceled[key], approval[key])


if __name__ == '__main__':
    unittest.main()
