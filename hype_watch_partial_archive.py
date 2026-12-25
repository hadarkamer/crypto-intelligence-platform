"""HYPE Watch 24h only: recover a missing capture from its immutable archive.

Never supplies rows to general Watch, Combined, discovery or 7/7 readers.
Use the original scorer, on the actual available same-symbol timeframes (no
invented rows), with the archive's official closed Spot HYPE quote. This is
explicitly distinct from a surviving operational score, which always wins.
"""
from copy import deepcopy
import math

import alert_engine
import research_max_pain_archive as archive

VERSION = 'hype-watch-partial-archive-24h-v1'


def recover(bundle, intake, observation, capture):
    """Return source row and verified scored slots, or fail closed."""
    s, manifest, rows = bundle['set'], bundle['manifest'], bundle['rows']
    sid = intake['snapshot_set_id']
    usable = archive._utc(intake['usable_from_utc'])
    available = archive._utc(s['available_at_utc'])
    created = archive._utc(s['created_at_utc'])
    if (s['snapshot_set_id'] != sid or s['payload_sha256'] != intake['parent_payload_sha256']
            or s['source'] != 'WATCH_SHARED' or s['method_version'] != archive.METHOD_VERSION
            or s['cutover_marker'] != archive.CUTOVER_MARKER
            or s['collection_status'] != 'COMPLETE' or s['research_eligible'] is not True
            or s['validation_status'] not in ('PASS', 'PARTIAL')
            or s['freshness_status'] not in ('FRESH', 'PARTIAL')
            or not archive.CUTOVER_TIME_UTC <= available <= created <= usable
            or available != archive._utc(intake['source_available_at_utc'])
            or created != archive._utc(intake['source_created_at_utc'])):
        raise ValueError('HYPE_PARTIAL_ARCHIVE_IDENTITY_INVALID')
    if (manifest['snapshot_set_id'] != sid or manifest['symbol'] != 'HYPE'
            or manifest['complete_7of7'] is not False
            or manifest['price_overlay_coherent'] is not True
            or archive._utc(manifest['created_at_utc']) != created
            or manifest['freshness_status'] != 'FRESH'
            or manifest['duplicate_timeframes'] or manifest['invalid_row_count'] != 0
            or not manifest['missing_timeframes']):
        raise ValueError('HYPE_PARTIAL_ARCHIVE_MANIFEST_INVALID')
    # A genuine 24h omission only, not a corrupt scored or duplicate input.
    if any(r.get('timeframe') == '24h' for r in observation['sources']['maxpain_operational_rows']):
        raise ValueError('HYPE_PARTIAL_ARCHIVE_CANNOT_OVERRIDE')
    prior = [r for r in observation['maxpain_slots'] if r.get('timeframe') == '24h']
    if len(prior) != 2 or {r.get('source_side') for r in prior} != {'LONG','SHORT'} or any(
            r.get('status') != 'MISSING_INPUT' or r.get('score') is not None for r in prior):
        raise ValueError('HYPE_PARTIAL_ARCHIVE_CANNOT_OVERRIDE')
    present = {r['timeframe'] for r in rows}
    if (not 1 <= len(rows) < 7 or len(present) != len(rows) or '24h' not in present
            or present != set(archive.REQUIRED_TIMEFRAMES) - set(manifest['missing_timeframes'])):
        raise ValueError('HYPE_PARTIAL_ARCHIVE_TIMEFRAME_INVALID')
    quote = None
    for r in rows:
        p = r['raw_provenance']
        if (r['snapshot_set_id'] != sid or r['symbol'] != 'HYPE'
                or r['row_valid'] is not True or r['freshness_status'] != 'FRESH'
                or archive._utc(r['created_at_utc']) != created
                or not archive._sha256_text(r['payload_sha256'])
                or r['price_source_policy_status'] != 'PASS' or r['validation_errors']
                or p.get('official_price_policy_version') != archive.OFFICIAL_PRICE_POLICY_VERSION
                or archive._price_policy_status('HYPE',r['price_source'],r['price_exchange'],
                    r['price_market'],r['price_pair'],r['price_instrument'],p.get('price_interval'))[0] != 'PASS'):
            raise ValueError('HYPE_PARTIAL_ARCHIVE_ROW_INVALID')
        for name in ('current_price','short_max_pain','long_max_pain','short_liquidation_amount','long_liquidation_amount'):
            v = r[name]
            if type(v) not in (int,float) or not math.isfinite(v) or v < 0 or ('amount' not in name and v == 0):
                raise ValueError('HYPE_PARTIAL_ARCHIVE_NUMERIC_INVALID')
        for stamp in (r['source_observed_at_utc'],r['price_fetched_at_utc'],p['price_observed_at_utc']):
            age = (available-archive._utc(stamp)).total_seconds()
            if not 0 <= age <= archive.DEFAULT_MAX_CAPTURE_SOURCE_AGE_MINUTES*60:
                raise ValueError('HYPE_PARTIAL_ARCHIVE_SOURCE_STALE')
        if archive._utc(p['price_candle_close_time_utc']) > archive._utc(r['price_fetched_at_utc']):
            raise ValueError('HYPE_PARTIAL_ARCHIVE_UNCLOSED_QUOTE')
        current = (r['current_price'],r['price_fetched_at_utc'],p['price_candle_open_time_utc'],p['price_candle_close_time_utc'])
        if quote is not None and current != quote:
            raise ValueError('HYPE_PARTIAL_ARCHIVE_QUOTE_MISMATCH')
        quote = current
    frozen = {'HYPE': []}
    alert_engine.build_opportunities(rows, capture_by_symbol=frozen)
    raw = next(r for r in rows if r['timeframe']=='24h')
    # Same per-TF validator as the original Watch capture. No missing amount
    # is substituted and no inactive target becomes a neutral scored side.
    fields = ('timeframe','current_price','rank','source_observed_at_utc','price_source',
        'price_pair','price_market','price_instrument','price_fetched_at_utc',
        'short_max_pain','long_max_pain','short_liquidation_amount','long_liquidation_amount')
    raw = {k:raw[k] for k in fields}
    slots = {}
    for side in ('LONG','SHORT'):
        slot = next((deepcopy(v) for v in frozen['HYPE'] if v['timeframe']=='24h' and v['source_side']==side),None)
        slots[side] = dict(slot,status='SCORED') if slot else dict(timeframe='24h',source_side=side,score=None,status='INACTIVE_TARGET')
    # The archive is only available at usable time, not at the earlier
    # operational scoring instant; no new reference minute is created.
    recovered = dict(observation,observed_at_utc=intake['usable_from_utc'])
    selected, status, reasons = capture._selection(recovered,raw,slots,[])
    if status != 'SELECTED':
        raise ValueError('HYPE_PARTIAL_ARCHIVE_SELECTION_UNKNOWN:'+','.join(reasons))
    return raw,slots,selected
