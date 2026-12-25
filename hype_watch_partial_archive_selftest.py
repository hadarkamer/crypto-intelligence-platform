"""Synthetic partial archive checks. No network, database or order I/O."""
from copy import deepcopy
import unittest

from hype_watch_inverse_selftest import AT, joined_capture, mapped, stamp
import research_max_pain_archive as archive
import selected_six_formula_source as source
import selected_six_formula_signal as rules
import selected_six_formula_store as store
from hype_watch_partial_archive import VERSION


def omitted(share=46, snapshot=7, wave='wave-fixture'):
    x = joined_capture(snapshot=snapshot, wave=wave)
    i,obs,fp=x['intake'],x['observation'],x['timeframe']['payload']
    stamp_at=i['usable_from_utc']
    obs['sources']['maxpain_operational_rows']=[]
    obs['maxpain_slots']=[dict(timeframe='24h',source_side=side,status='MISSING_INPUT',score=None)
                          for side in ('SHORT','LONG')]
    fp['timeframe_provenance']['24h']=dict(source_row=None,slots_by_source_side={
        r['source_side']:deepcopy(r) for r in obs['maxpain_slots']},
        selection_status='UNKNOWN',selected_source_side=None,selected_base_direction=None)
    fp['evaluations'][0].update(match_status='UNKNOWN',selection_status='UNKNOWN')
    r=dict(snapshot_set_id=snapshot,symbol='HYPE',rank=4,timeframe='24h',current_price=100,
        short_max_pain=101,long_max_pain=95,short_liquidation_amount=share,long_liquidation_amount=100-share,
        source_observed_at_utc=stamp_at,price_fetched_at_utc=stamp_at,price_source='hyperliquid',
        price_exchange='hyperliquid',price_market='spot',price_pair='HYPE/USDT',price_instrument='@107',
        row_valid=True,freshness_status='FRESH',price_source_policy_status='PASS',validation_errors=[],
        created_at_utc=stamp_at,payload_sha256='c'*64,raw_provenance=dict(
            official_price_policy_version=archive.OFFICIAL_PRICE_POLICY_VERSION,price_interval='1m',
            price_observed_at_utc=stamp_at,price_candle_open_time_utc=stamp(AT-60000),
            price_candle_close_time_utc=stamp(AT)))
    x['partial_hype_archive']=dict(set=dict(snapshot_set_id=snapshot,payload_sha256=i['parent_payload_sha256'],
        source='WATCH_SHARED',method_version=archive.METHOD_VERSION,cutover_marker=archive.CUTOVER_MARKER,
        collection_status='COMPLETE',research_eligible=True,validation_status='PARTIAL',freshness_status='PARTIAL',
        available_at_utc=stamp_at,created_at_utc=stamp_at),
        manifest=dict(snapshot_set_id=snapshot,symbol='HYPE',complete_7of7=False,price_overlay_coherent=True,
            duplicate_timeframes=[],invalid_row_count=0,freshness_status='FRESH',created_at_utc=stamp_at,
            missing_timeframes=[v for v in archive.REQUIRED_TIMEFRAMES if v!='24h']),rows=[r])
    return x


class PartialHypeTests(unittest.TestCase):
    def test_partial_24h_matches_or_rejects_by_original_share(self):
        self.assertEqual(mapped(omitted(46))['arm'],'MATCH')
        result=mapped(omitted(58))
        self.assertEqual((result['arm'],result['recovered_source']),('NO_MATCH',VERSION))

    def test_original_intake_and_btc_wave_retained(self):
        row=omitted()
        r=mapped(row)
        self.assertEqual(r['wave'],'wave-fixture')
        self.assertEqual(r['candidate']['snapshot']['capture_identity']['recovered_source'],VERSION)
        self.assertEqual(r['candidate']['snapshot']['valid_until_ms'],
            rules.next_full_minute_ms(r['candidate']['snapshot']['received_at_ms'])+60000-1)
        state=store._initial(AT-1);state['hype_activated_ms']=AT-1
        self.assertEqual(source.select_hype_wave_candidates(state,[r],AT+65000),1)
        self.assertEqual(source.select_hype_wave_candidates(state,[r],AT+65000),0)

    def test_missing_invalid_stale_wrong_source_and_late_row_all_unknown(self):
        edits=[lambda x:x['rows'].clear(),
               lambda x:x['rows'][0].update(row_valid=False),
               lambda x:x['rows'][0].update(source_observed_at_utc=stamp(AT-46*60000)),
               lambda x:x['rows'][0].update(price_instrument='WRONG'),
               lambda x:x['rows'][0].update(created_at_utc=stamp(AT+60000)),
               lambda x:x['set'].update(payload_sha256='d'*64),
               lambda x:x['manifest'].update(duplicate_timeframes=['24h'])]
        for edit in edits:
            with self.subTest(edit=edit):
                row=omitted()
                edit(row['partial_hype_archive'])
                self.assertEqual(mapped(row)['arm'],'UNKNOWN')

    def test_original_score_not_overridden(self):
        row=joined_capture(share=55)
        row['partial_hype_archive']=omitted()['partial_hype_archive']
        self.assertEqual(mapped(row)['arm'],'NO_MATCH')
        # Invalid existing score does not trigger archive recovery.
        row['observation']['maxpain_slots'][0]['score']=-1
        self.assertEqual(mapped(row)['arm'],'UNKNOWN')

    def test_full_7_of_7_guard_unchanged(self):
        row=omitted()
        a=row['partial_hype_archive']
        self.assertIn('symbol group is not 7/7 complete',archive._snapshot_validation_errors(
            a['set'],a['manifest'],a['rows'],symbol='HYPE',
            decision_time=archive._utc(row['intake']['usable_from_utc']),max_age_minutes=45))

    def test_expired_original_window_never_replays(self):
        r=mapped(omitted())
        state=store._initial(AT-1);state['hype_activated_ms']=AT-1
        self.assertEqual(source.select_hype_wave_candidates(state,[r],AT+120000),0)
        self.assertEqual(next(iter(state['episodes'].values()))['status'],'ORIGINAL_ENTRY_WINDOW_EXPIRED')


if __name__=='__main__':
    unittest.main()
