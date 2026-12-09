"""Network-free regression of real Watch mapping and source causal reducers."""
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
import unittest
from unittest.mock import patch

import alert_delivery_policy
import selected_six_formula_source as source
import selected_six_formula_store as store
import selected_six_formula_signal as rules
import selected_six_formula_signal_selftest as fixtures
from selected_six_formula_source_fixtures import watch_capture

AT = 1_794_657_600_000


def stamp(value):
    return datetime.fromtimestamp(value/1000, timezone.utc)


def native_event(**updates):
    row = dict(event_id=17, symbol='BTC', direction='SHORT', timeframe='48h', event_kind='ALERT',
        event_type='MAX_PAIN_ALERT', capture_stage='TELEGRAM_ALERT', delivery_status='DELIVERED',
        alert_time_utc=stamp(AT), delivered_at_utc=stamp(AT+1000), created_at=stamp(AT+1100),
        target_price=98., score=80., engine_snapshot={})
    row.update(updates)
    return row


class SourceTests(unittest.TestCase):
    @patch.object(alert_delivery_policy, 'SELECTED_EXPERIMENTAL_RULES',
        alert_delivery_policy.SELECTED_EXPERIMENTAL_RULES | {rules.OCONF0034_13})
    def test_real_watch_shape_without_invented_oi_window_timestamp(self):
        score, decision, raw = watch_capture(AT)
        self.assertNotIn('latest_time',raw['SOL']['regime']['windows']['1h'])
        mapped = source.map_watch_capture(score,decision,raw,AT+10)
        self.assertEqual(mapped['errors'],[])
        self.assertEqual({x['formula_id'] for x in mapped['candidates']},
            {rules.SFF1361,rules.OCONF0034_13,rules.XRP_LIQUIDITY_INVERSE})
        sol = next(x['snapshot'] for x in mapped['candidates'] if x['formula_id']==rules.SFF1361)
        self.assertEqual(sol['inputs']['one_hour_price_change_fraction']['observed_at_ms'],AT)
        self.assertEqual(Decimal(sol['inputs']['one_hour_price_change_fraction']['value']),Decimal('.001'))
        self.assertNotIn('price_history_complete_24h',sol['inputs'])
        self.assertEqual({x['symbol'] for x in mapped['confirmations']}, {'BTC', 'ETH', 'HYPE', 'SOL', 'DOGE'})
        self.assertEqual(len(mapped['confirmations']), 5)
        for confirmation in mapped['confirmations']:
            self.assertEqual(confirmation['observed_at_ms'], AT+10)
            self.assertEqual(confirmation['valid_until_ms'], AT+source.SOURCE_WINDOW_MS)

    def test_oconf_ranks_valid_native_confirmations_by_score_timeframe_then_identity(self):
        def item(identity, timeframe, score, **changes):
            return dict(dict(item_id=identity, timeframe=timeframe, score=score, side='LONG',
                maxpain_confirmation={'status': 'CONFIRMED'}, target_price=98, current_price=100,
                target_direction='DOWN'), **changes)

        winner = item('a', '24h', 85)
        items = [item('b', '24h', 85), item('a', '12h', 84), winner, item('0', '48h', 85),
            item('0', '12h', 90, calculation_validation_errors=['bad']),
            item('0', '12h', 90, maxpain_confirmation={'status': 'UNCONFIRMED'}),
            item('0', '12h', 90, target_price='NaN'),
            item('0', '12h', 90, target_direction='UP')]
        self.assertIs(source._select_oconf_confirmation(items), winner)
        self.assertIs(source._select_oconf_confirmation(reversed(items)), winner)

    @patch.object(alert_delivery_policy, 'SELECTED_EXPERIMENTAL_RULES',
        alert_delivery_policy.SELECTED_EXPERIMENTAL_RULES | {rules.OCONF0034_13})
    def test_oconf_uses_available_time_and_confirmations_without_derivative_scores(self):
        state = store._initial(AT-1)
        with patch.object(store, 'initialize'), patch.object(store, 'load', return_value=state), \
                patch.object(store, 'save'):
            def capture(identity, received, target, *, has_flow):
                snapshot = source._base(identity, 'HYPE', 'SHORT', received, received)
                for key, value in (('target_price', target), ('confirmation_type', 'MP'),
                                   ('confirmation_confirmed', True)):
                    source._field(snapshot, key, value)
                item = dict(formula_id=rules.OCONF0034_13, snapshot=snapshot, metadata={})
                mapped = dict(confirmations=[snapshot], candidates=[item] if has_flow else [], errors=[])
                with patch.object(source, 'map_watch_capture', return_value=mapped):
                    return source.capture_watch(None, 'test', None, None, None, received)['added']

            key = rules.OCONF0034_13 + ':HYPE'
            gap = rules.EPISODE_GAP_MS
            self.assertEqual(capture('first', AT, 100, has_flow=False), 0)
            first = state['episodes'][key]['identity']
            self.assertEqual(capture('second', AT+gap, 100.4, has_flow=True), 1)
            self.assertEqual(state['episodes'][key]['identity'], first)
            self.assertEqual(state['episodes'][key]['last_seen_ms'], AT+gap)
            pending = next(iter(state['candidates'].values()))
            self.assertEqual(pending['prior_confirmations'][0]['source_event_id'], 'first')
            self.assertEqual(capture('third', AT+gap+1, 100.6, has_flow=False), 0)
            third = state['episodes'][key]['identity']
            self.assertNotEqual(third, first)
            self.assertEqual(capture('fourth', AT+2*gap+2, 100.6, has_flow=False), 0)
            self.assertNotEqual(state['episodes'][key]['identity'], third)

    def test_pass_does_not_renew_old_positioning_and_missing_member_rejects(self):
        score,_,_ = watch_capture(AT)
        coin = deepcopy(score['coins']['SOL'])
        for name in ('price_fetched_at','oi_fetched_at'):
            coin['sources']['positioning'][name]=stamp(AT-660_000).isoformat()
        with self.assertRaises(ValueError):
            source._family(coin,'positioning','now',AT,AT+10)
        coin=deepcopy(score['coins']['SOL'])
        coin['models']['positioning']['time_families']['short']['members'][1]['available']=False
        with self.assertRaises(ValueError):
            source._family(coin,'positioning','short',AT,AT+10)

    def test_ct_real_delivery_availability_never_moves_to_poll_time(self):
        candidate=source.map_delivered_alert(native_event(),AT+120_000)
        self.assertEqual(candidate['snapshot']['received_at_ms'],AT+1100)
        state=store._initial(AT+2000)
        self.assertEqual(source._capture_candidates(state,[candidate]),0)

    def test_ct_unapproved_nonnative_and_bad_values_fail_closed(self):
        changes=[dict(symbol=s) for s in ('BNB','ZEC','ADA')]+[
            dict(capture_stage='OBSERVED'),dict(delivery_status='UNKNOWN'),dict(target_price=None),
            dict(target_price=float('nan')),dict(score=float('inf')),
            *[dict(engine_snapshot={k:None}) for k in ('inverse_analysis','archive_only','telegram_archive')],
            dict(engine_snapshot={'source_scope':'DEMO'})]
        for change in changes:
            with self.subTest(change=change),self.assertRaises((ValueError,ArithmeticError)):
                source.map_delivered_alert(native_event(**change))

    def test_xrp_episodes_are_distinct_by_timeframe(self):
        state=store._initial(AT-1)
        identities=[]
        for tf in ('48h','3d'):
            snapshot=source._base(tf,'XRP','LONG',AT,AT+1)
            source._field(snapshot,'target_price',102)
            identities.append(source._episode(state,dict(formula_id=rules.XRP_LIQUIDITY_INVERSE,
                snapshot=snapshot,metadata=dict(timeframe=tf)))[0])
        self.assertNotEqual(*identities)

    @patch.object(alert_delivery_policy, 'SELECTED_EXPERIMENTAL_RULES',
        alert_delivery_policy.SELECTED_EXPERIMENTAL_RULES | {rules.CT009})
    def test_forming_target_touch_suppresses_before_any_approval(self):
        current,prior=fixtures.make_ct009()
        at=fixtures.AT
        state=store._initial(at-1000)
        state['delivered_alerts']=prior
        source._capture_candidates(state,[dict(formula_id=rules.CT009,snapshot=current,
            metadata=dict(cycle_id='veto',timeframe='3d'))])
        self.assertEqual(source.evaluate_ready(state,[(at+60_000,100,101,97,100)],at+70_000),0)
        self.assertEqual(state['active'],[])
        self.assertEqual(state['intents'],[])
        self.assertEqual(state['counters']['target_reached_before_approval'],1)

    @patch.object(alert_delivery_policy, 'SELECTED_EXPERIMENTAL_RULES',
        alert_delivery_policy.SELECTED_EXPERIMENTAL_RULES | {rules.OCONF0034_13})
    @patch.object(store.contract, 'new_entry_allowed', return_value=True)
    def test_midminute_oconf_ignores_earlier_low_but_honors_new_live_trade(self, _new_entry_allowed):
        current,prior=fixtures.make_oconf()
        at=fixtures.AT
        state=store._initial(at-1000)
        state['confirmations']=prior
        source._capture_candidates(state,[dict(formula_id=rules.OCONF0034_13,snapshot=current,
            metadata=dict(cycle_id='live',timeframe='3d'))])
        self.assertEqual(source.evaluate_ready(state,[(at,100,101,97,100)],at+10_000),1)
        self.assertEqual(source.observe_cancellations(state,[(at,100,101,97,100)],at+11_000),0)
        self.assertEqual(source.observe_cancellations(state,[(at,100,101,97,97)],at+12_000),1)

    def test_ct_compact_history_keeps_values_and_original_ids_within_bound(self):
        rows=[[str(i),'BTC',AT-i*1000,AT-i*1000+10,AT-i*1000+600_000,'48h','98',80]
              for i in range(source.MAX_HISTORY)]
        state=store._initial(AT)
        state['delivered_alerts']=rows
        self.assertLess(len(store._encode(state)),store.MAX_BYTES)
        expanded=source._delivered_history(rows)
        self.assertEqual(expanded[-1]['source_event_id'],rows[-1][0])
        self.assertEqual(expanded[-1]['inputs']['maxpain_score']['value'],80)

    @patch.object(alert_delivery_policy, 'SELECTED_EXPERIMENTAL_RULES',
        alert_delivery_policy.SELECTED_EXPERIMENTAL_RULES | {rules.OCONF0034_13})
    @patch.object(store.contract, 'new_entry_allowed', return_value=True)
    def test_delayed_oconf_pins_causal_predecessor_at_24h_boundary(self, _new_entry_allowed):
        current,history=fixtures.make_oconf()
        at=fixtures.AT
        older=deepcopy(history[0])
        for key in ('observed_at_ms','received_at_ms','valid_until_ms'):
            shift=at-store.DAY_MS-older['observed_at_ms']
            if key=='observed_at_ms': delta=shift
            older[key]+=delta
        for field in older['inputs'].values():
            for key in ('observed_at_ms','received_at_ms','valid_until_ms'): field[key]+=delta
        state=store._initial(at-1000)
        state['confirmations']=[older]
        item=dict(formula_id=rules.OCONF0034_13,snapshot=current,metadata=dict(cycle_id='delayed',timeframe='3d'))
        source._capture_candidates(state,[item])
        pending=next(iter(state['candidates'].values()))
        self.assertEqual(pending['prior_confirmations'][0]['source_event_id'],older['source_event_id'])
        state['confirmations']=[]
        source.store.prune(state,at+10_000)
        self.assertEqual(source.evaluate_ready(state,[(at,100,101,99.9,100)],at+10_000),1)


if __name__=='__main__':
    unittest.main()
