"""Commit a dimension-checked Coin map capture and its protected numerical evidence in the bridge's existing private evidence row."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, contextmanager
import hashlib
import json
import math
import os
import re
from pathlib import Path
import socket
import tempfile

# The original evidence keys are on disk in accepted jobs. Scope by the ledger identity.
KEY = 'measured_btc_v1'
PARTIAL = 'measured_btc_partial_v1'
FD = 'COINGLASS_MEASURED_ACK_FD'
SOURCE = 'measured-source.json'
UPGRADE = 'measured-enriched.json'
MAX_RECORD = 2 * 1024 * 1024
MAX_IMAGE = 4 * 1024 * 1024
RETAIN_DIAGNOSTIC = """INSERT INTO public.ai_collection_bridge_evidence AS e(job_id,image_png,diagnostic)
    VALUES(%s,%s,%s) ON CONFLICT(job_id) DO UPDATE SET
    image_png=CASE WHEN e.diagnostic ?| ARRAY['measured_btc_v1','measured_btc_partial_v1']
                   THEN e.image_png ELSE EXCLUDED.image_png END,
    diagnostic=EXCLUDED.diagnostic || coalesce(
        (SELECT jsonb_object_agg(k,v) FROM jsonb_each(e.diagnostic) AS item(k,v)
         WHERE k IN ('measured_btc_v1','measured_btc_partial_v1')), '{}'::jsonb)"""
EXPIRE_IMAGES = """UPDATE public.ai_collection_bridge_evidence AS e SET image_png=NULL
    WHERE created_at<now()-interval '6 hours' AND image_png IS NOT NULL AND
    (NOT (e.diagnostic ?| ARRAY['measured_btc_v1','measured_btc_partial_v1']) OR EXISTS
        (SELECT 1 FROM public.ai_collection_bridge_jobs j WHERE j.id=e.job_id AND j.status='ready'))"""


def _numeric_price_receipt(step):
    """Allow only printed axis numbers and chart geometry, never arbitrary OCR text."""
    from modern_map_evidence import PRICE
    def price(value):
        return isinstance(value,str) and len(value)<=40 and value.isascii() and re.fullmatch(PRICE,value)
    def coordinate(value):
        return type(value) in (float,int) and -32768<=value<=32768
    receipt={'status':step['status']}
    for key in ('reference','raw_direct_reference','opening_reference','closing_reference'):
        if key in step and (step[key] is None or price(step[key])):
            receipt[key]=step[key]
    for key in ('ticks','direct_marks','ocr_marks','occluded_ticks'):
        if isinstance(step.get(key),list):
            receipt[key]=[{axis:m[axis] for axis in ('text','x','y') if axis in m}
                          for m in step[key][:1600] if isinstance(m,dict) and price(m.get('text'))
                          and coordinate(m.get('y')) and ('x' not in m or coordinate(m['x']))]
    if isinstance(step.get('pointer_evidence'),list):
        allowed={'absent_on_pointer_off_axis','at_reference_tag','fixed_label_on_pointer_off_axis',
                 'different_label_on_pointer_off_axis','ambiguous_pointer_off_axis','blank_pointer_row_adjacent_to_tick',
                 'blank_pointer_row_adjacent_to_tag'}
        receipt['pointer_evidence']=[{'text':v['text'],'x':v['x'],'y':v['y'],'reason':v['reason'],
                                      **({'printed':v['printed']} if price(v.get('printed')) else {})}
            for v in step['pointer_evidence'][:32] if isinstance(v,dict) and v.get('reason') in allowed
            and price(v.get('text')) and coordinate(v.get('x')) and coordinate(v.get('y'))]
    refinement=step.get('tag_refinement')
    if isinstance(refinement,dict) and (price(refinement.get('partial')) or (
            refinement.get('reason')=='tag_word_missing' and 'partial' not in refinement)) and refinement.get('status') in {
            'read','unconfirmed','ink_touches_crop','tag_shape_unconfirmed','budget_exhausted','ocr_timed_out','ocr_runtime_unavailable','ocr_process_failed'}:
        item={'status':refinement['status']}
        if 'partial' in refinement:
            item['partial']=refinement['partial']
        if refinement.get('reason') in ('tag_border_in_word_box','tag_word_missing','tag_words_split','tag_rim_artifacts'):
            item['reason']=refinement['reason']
        if type(refinement.get('cache_hit')) is bool:
            item['cache_hit']=refinement['cache_hit']
        if price(refinement.get('text')) and type(refinement.get('confidence')) in (float,int) and 0<=refinement['confidence']<=100:
            item.update(text=refinement['text'],confidence=refinement['confidence'])
        receipt['tag_refinement']=item
    if isinstance(step.get('tag_rim_artifacts'),list):
        receipt['tag_rim_artifacts'] = [
            {k:item[k] for k in ('text','x','y','reason')} for item in step['tag_rim_artifacts'][:16]
            if isinstance(item,dict) and price(item.get('text')) and coordinate(item.get('x'))
            and coordinate(item.get('y')) and item.get('reason') in ('rounded_badge_corner','occluded_tick_at_rim')]
    proof = step.get('rounded_reference_proof')
    if (isinstance(proof,dict) and type(proof.get('source_rows')) is int and 2<=proof['source_rows']<=1600
            and isinstance(proof.get('interval'),list) and len(proof['interval'])==2
            and all(price(v) for v in proof['interval'])
            and isinstance(proof.get('line_rows'),list) and 1<=len(proof['line_rows'])<=5
            and all(type(y) is int and 0<=y<=32768 for y in proof['line_rows'])):
        receipt['rounded_reference_proof'] = {k:proof[k] for k in ('source_rows','interval','line_rows')}
    if type(step.get('band_edge_line_row')) is int and coordinate(step['band_edge_line_row']):
        receipt['band_edge_line_row'] = step['band_edge_line_row']
    if isinstance(step.get('reference_candidates'),list):
        receipt['reference_candidates']=[value for value in step['reference_candidates'][:1600] if price(value)]
    if type(step.get('ocr_cache_hit')) is bool:
        receipt['ocr_cache_hit']=step['ocr_cache_hit']
    if step.get('method') in ('dom_canvas','tesseract','source_corroborated_vision','fresh_identical_chart'):
        receipt['method']=step['method']
    for key in ('tag_y','tick_residual','tag_residual'):
        if key in step and (step[key] is None or coordinate(step[key])):
            receipt[key]=step[key]
    if isinstance(step.get('tag_bands'),list):
        receipt['tag_bands']=[list(v) for v in step['tag_bands'][:1600] if isinstance(v,(tuple,list))
                              and len(v)==2 and all(coordinate(n) for n in v)]
    rect=step.get('plot_rect')
    if isinstance(rect,(list,tuple)) and len(rect)==4 and all(coordinate(v) for v in rect):
        receipt['plot_rect']=list(rect)
    for key in ('ocr_calls','elapsed_ms','ocr_elapsed_ms','timeout_ms','exit_code'):
        value=step.get(key)
        if (type(value) in (int,float) and -255<=value<=3600000) or (key=='exit_code' and key in step and value is None):
            receipt[key]=value
    if step.get('condition') in ('verified','axis_geometry_invalid','tag_missing_or_ambiguous','reference_conflict',
            'reference_missing','reference_tag_incomplete','reference_tag_ambiguous','pointer_price_unverified','tick_position_conflict','ticks_insufficient','tick_span_insufficient',
            'axis_position_conflict','axis_crop_outside_budget','reference_line_missing','ocr_process_failed','ocr_timed_out','ocr_runtime_unavailable'):
        receipt['condition']=step['condition']
    return receipt


def _comparison_operand(operand):
    """Preserve the operands of a failed epoch comparison, limited to typed market fields."""
    from modern_map_overview import _FIELDS
    keys={*_FIELDS,'source_time','column_time','reference','sidebar_levels','raw_sidebar_rows','unreadable_sidebar_containers',
          'duplicate_sidebar_levels','ambiguous_fields','raw_price','raw_value','raw_distance_pct','display_values',
          'chart_regions','chart_groups','sidebar_rows','native_bins_inspected','side','colour','prices'}
    token=re.compile(r'(?:\$?\s*[+−-]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?\s*(?:[KMBT%]|s|m|h|min|minutes?)?'
                     r'|\d{2}:\d{2}|\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z)')
    def project(value,depth=0):
        if depth>5:
            return None
        if isinstance(value,dict):
            return {k:project(v,depth+1) for k,v in value.items() if k in keys}
        if isinstance(value,list):
            return [project(item,depth+1) for item in value[:1600]]
        if type(value) in (int,float) and math.isfinite(value):
            return value
        if isinstance(value,str) and len(value)<=64 and (token.fullmatch(value)
                or value in {*keys,'above','below','green','yellow','blue','sidebar_shape'}):
            return value
        return None
    return project(operand)


def _observation_receipts(stages):
    receipts = {}
    iso_utc = r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z'
    amount = r'(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?[KMBT]?'
    clock_fields = {'post_failure_observed_at':iso_utc, 'post_failure_source_time':iso_utc,
                    'post_failure_raw_updated_at':r'(?:[01]\d|2[0-3]):[0-5]\d',
                    **{'post_failure_raw_'+k:amount for k in ('total','above_total','below_total')}}
    for step in stages:
        name, status = step.get('name'), step.get('status')
        if name == 'map_navigation' and status == 'failed':
            from modern_map_basic_numbers import BASIC_SYMBOLS, BASIC_RANGES, coin_map_url
            nav = step.get('navigation')
            if not isinstance(nav, dict): continue
            routes = {coin_map_url(s, m) for s in BASIC_SYMBOLS for m in (1, 2, 3)}
            safe = {}
            for key in ('expected_url', 'observed_url'):
                if isinstance(nav.get(key), str) and nav[key] in routes:
                    safe[key] = nav[key]
            for key in ('expected_symbol', 'observed_symbol'):
                if nav.get(key) in BASIC_SYMBOLS:
                    safe[key] = nav[key]
            for key in ('expected_model', 'selected_model'):
                if type(nav.get(key)) is int and nav[key] in (1, 2, 3):
                    safe[key] = nav[key]
            for key in ('expected_range', 'observed_range'):
                if nav.get(key) in BASIC_RANGES:
                    safe[key] = nav[key]
            for key in ('mode_coin', 'loading', 'plot_populated'):
                if type(nav.get(key)) is bool: safe[key] = nav[key]
            if nav.get('phase') in ('entry_navigation', 'entry_model_plot', 'model_selection',
                                      'model_plot_settling', 'range_selection', 'requested_plot_settling'):
                safe['phase'] = nav['phase']
            if isinstance(nav.get('source_time'), str) and re.fullmatch(iso_utc, nav['source_time']):
                safe['source_time'] = nav['source_time']
            receipts[name] = safe
        elif name == 'basic_reobserve' and status == 'discarded':
            conditions = {'closing_column_changed','source_epoch_or_values_changed',
                          'closing_reference_changed','closing_significant_regions_changed'}
            if step.get('condition') in conditions:
                receipt = {'condition':step['condition']}
                for key in ('opening_source_time','closing_source_time','opening_column_time','closing_column_time','column_time'):
                    if isinstance(step.get(key),str) and re.fullmatch(iso_utc,step[key]):
                        receipt[key] = step[key]
                digest = step.get('discarded_image_sha256')
                if isinstance(digest,str) and re.fullmatch(r'[a-f0-9]{64}',digest):
                    receipt['discarded_image_sha256'] = digest
                binding = step.get('discarded_vision_binding')
                if isinstance(binding, str) and re.fullmatch(r'[a-f0-9]{64}', binding):
                    receipt['discarded_vision_binding'] = binding
                from modern_map_overview import _FIELDS
                if step.get('field') in (*_FIELDS,'source_time','sidebar_levels','raw_sidebar_rows','duplicate_sidebar_levels'):
                    receipt['field'] = step['field']
                receipts[name] = receipt
        elif name in ('basic_opening_price_readout','basic_closing_price_readout') and status in ('observed','failed'):
            receipts[name]=_numeric_price_receipt(step)
        elif name in ('basic_opening_visual_intervention','basic_closing_visual_intervention') and status in ('ok','failed','skipped'):
            # The source image and the provider's free text belong to the private evidence
            # path. Only the reader's bounded audit fields travel with this checkpoint.
            receipt = {'status':status}
            for key in ('initial_condition','condition','proof_condition','last_step','vision_status','vision_delivery_state','independent_source'):
                value = step.get(key)
                if isinstance(value,str) and re.fullmatch(r'[a-z][a-z0-9_]{0,79}',value):
                    receipt[key] = value
            for key in ('source_time','column_time'):
                value = step.get(key)
                if isinstance(value,str) and re.fullmatch(iso_utc,value):
                    receipt[key] = value
            if step.get('vision_question') in ('read_tag','identify_roles','trace_line','calibrate_axis','locate_plot','read_column','read_levels'):
                receipt['vision_question'] = step['vision_question']
            if step.get('action') in ('move_cursor','read_column_value','widen_chart_region'):
                receipt['action'] = step['action']
            binding = step.get('vision_binding')
            if isinstance(binding,str) and re.fullmatch(r'[a-f0-9]{64}',binding):
                receipt['vision_binding'] = binding
            for key in ('vision_elapsed_ms','elapsed_ms'):
                value = step.get(key)
                if type(value) in (int,float) and 0 <= value <= 3600000:
                    receipt[key] = value
            receipts[name] = receipt
        elif name in ('basic_opening_axis_motion','basic_closing_axis_motion') and status in ('ok','failed'):
            from modern_map_evidence import PRICE
            motion = {'status':status}
            for key in ('initial_condition', 'condition', 'proof_condition', 'motion_condition'):
                if isinstance(step.get(key), str) and re.fullmatch('[a-z][a-z0-9_]{0,64}', step[key]):
                    motion[key] = step[key]
            if isinstance(step.get('column_time'), str) and re.fullmatch(iso_utc,step['column_time']):
                motion['column_time'] = step['column_time']
            for key in ('off_source','last_step','stationary_tag_proof','vision_status','vision_delivery_state'):
                if isinstance(step.get(key), str) and re.fullmatch('[a-z][a-z0-9_]{0,40}', step[key]):
                    motion[key]=step[key]
            for key in ('captures','ocr_calls','ocr_elapsed_ms','elapsed_ms','screenshots','screenshot_ms',
                        'pointer_wait_ms','acquire_ms','decode_ms','decode_reserve_ms','vision_elapsed_ms'):
                if type(step.get(key)) in (int,float) and 0 <= step[key] <= 3600000:
                    motion[key] = step[key]
            for key, allowed in (
                ('vision_question', {'trace_line', 'read_tag', 'identify_roles'}),
                ('followup_action', {'move_cursor', 'read_column_value', 'widen_chart_region'}),
            ):
                if isinstance(step.get(key), str) and step[key] in allowed:
                    motion[key] = step[key]
            precision = step.get('display_precision')
            if isinstance(precision, str) and len(precision) <= 40 and re.fullmatch(r'[0-9]+(?:\.[0-9]+)?', precision):
                motion['display_precision'] = precision
            binding = step.get('vision_binding')
            if isinstance(binding, str) and re.fullmatch(r'[a-f0-9]{64}', binding):
                motion['vision_binding'] = binding
            for key in ('line_row', 'verified_line_periods', 'total_line_periods'):
                value = step.get(key)
                if type(value) is int and 0 <= value <= 32768:
                    motion[key] = value
            for key in ('reference','cursor_values'):
                values = [step.get(key)] if key == 'reference' else step.get(key)
                if (isinstance(values,list) and len(values) == (1 if key=='reference' else 2)
                        and all(isinstance(v,str) and len(v)<=40 and v.isascii() and re.fullmatch(PRICE,v) for v in values)):
                    motion[key] = values[0] if key == 'reference' else values
            receipts[name] = motion
        elif name in ('basic_start_observation','basic_end_observation') and status=='ok':
            receipts[name]=_comparison_operand(step)
        elif name in ('basic_compare_reference','basic_compare_column','basic_compare_regions','basic_compare_market') and status=='failed':
            receipts[name]={k:_comparison_operand(step.get(k)) for k in ('expected','received')}
        elif name in ('opening_column_from_visible_crosshair','closing_column_from_visible_crosshair',
                      'opening_column_from_visible_tooltip','closing_column_from_visible_tooltip') and status=='ok':
            value=step.get('source_timestamp')
            if isinstance(value,str) and re.fullmatch(r'\d{1,2}/\d{1,2} \d{1,2}:\d{2}',value):
                receipts[name]={'source_timestamp':value, **{k:step[k] for k in ('pointer_x','pointer_y')
                                if type(step.get(k)) is int and 0<=step[k]<32768}}
        elif name == 'post_failure_market_observation' and status in ('observed','unavailable','stale_or_unverified_time'):
            receipts[name] = {'status':status, **{k:step[k] for k,pattern in clock_fields.items() if k in step
                and (step[k] is None or isinstance(step[k],str) and len(step[k])<=40 and re.fullmatch(pattern,step[k]))}}
        elif name == 'basic_native_domain_readout' and status == 'observed':
            from modern_map_evidence import AMOUNT, PRICE
            receipt = {'status':status}
            fields = {**dict.fromkeys(('raw_box_total','raw_market_total','raw_above_total','raw_below_total'),AMOUNT),
                      **dict.fromkeys(('raw_reference','raw_price_low','raw_price_high'),PRICE),
                      **dict.fromkeys(('absolute_delta','rounding_tolerance'),r'[0-9]+(?:\.[0-9]+)?'),
                      'source_time':iso_utc}
            for key,pattern in fields.items():
                raw=step.get(key)
                if isinstance(raw,str) and raw.isascii() and len(raw)<=64 and re.fullmatch(pattern,raw):
                    receipt[key]=raw
            if type(step.get('totals_match')) is bool:
                receipt['totals_match']=step['totals_match']
            if step.get('count_mode')=='Right edge':
                receipt['count_mode']='Right edge'
            rect=step.get('plot_rect')
            if (isinstance(rect,list) and len(rect)==4 and all(type(v) is int for v in rect)
                    and 0<=rect[0]<rect[2] and 0<=rect[1]<rect[3]):
                receipt['plot_rect']=rect
            receipts[name]=receipt
        elif name == 'chart_obstruction' and status in ('clear','partial'):
            receipt = {'status':status}
            for key in ('cards','eligible','close_attempts'):
                if type(step.get(key)) is int and step[key] >= 0:
                    receipt[key] = step[key]
            for key in ('covered','unknown'):
                if isinstance(step.get(key),list):
                    receipt[key] = [rect for rect in step[key] if isinstance(rect,list) and len(rect)==4
                                    and all(type(n) is int for n in rect) and rect[0]<rect[2] and rect[1]<rect[3]]
            receipts[name] = receipt
        elif name in ('opening_prior_cursor_probe','opening_latest_cursor_probe',
                      'closing_prior_cursor_probe','closing_latest_cursor_probe') and status in ('observed','failed'):
            receipt={'status':status}
            for key,limit in (('tooltip_count',10000),('axis_time_count',10000),('displayed_lag_seconds',604800)):
                val=step.get(key)
                if type(val) is int and 0<=val<=limit:receipt[key]=val
            value=step.get('displayed_time')
            if isinstance(value,str) and re.fullmatch(r'(?:0?[1-9]|1[0-2])/(?:0?[1-9]|[12]\d|3[01]) (?:[01]?\d|2[0-3]):[0-5]\d',value):
                receipt['displayed_time']=value
            receipts[name]=receipt
    return receipts


def retain_motion_evidence(image_path, frames):
    """Keep protected crops with a rejected observation, under the existing image limit.

    The opening screenshot stays at its original coordinates. Diagnostic panels are
    below it, in pointer order. Full numerical checkpoints never use this image.
    """
    from io import BytesIO
    from PIL import Image
    from modern_map_evidence import PRICE

    if not frames or not image_path.is_file():
        return None
    prepared = []
    try:
        for state in ('y1', 'y2', 'off'):
            frame = frames.get(state)
            if frame is None:
                continue
            raw, rect, point = frame['png'], frame['clip_css'], frame['pointer_css']
            phase, stamp = frame['phase'], frame['column_time']
            if (not isinstance(raw, bytes) or len(raw) > 192 * 1024
                    or phase not in ('opening', 'closing') or not isinstance(stamp, str)
                    or not re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?(?:Z|\+00:00)', stamp)
                    or not isinstance(rect, (tuple, list)) or len(rect) != 4
                    or not all(type(v) is int and 0 <= v <= 8192 for v in rect)
                    or not isinstance(point, (tuple, list)) or len(point) != 2
                    or not all(type(v) in (float, int) and 0 <= v <= 8192 for v in point)):
                return None
            if prepared and (phase, stamp, list(rect)) != (prepared[0][1]['phase'],
                    prepared[0][1]['column_time'], prepared[0][1]['clip_css']):
                return None
            with Image.open(BytesIO(raw)) as panel:
                if (panel.format != 'PNG' or panel.size != tuple(rect[2:])
                        or panel.width * panel.height > 1_500_000):
                    return None
                pixels = panel.convert('RGB')
            marks = []
            for mark in frame.get('marks', [])[:100]:
                if (isinstance(mark, dict) and isinstance(mark.get('text'), str)
                        and len(mark['text']) <= 40 and mark['text'].isascii() and re.fullmatch(PRICE, mark['text'])
                        and all(type(mark.get(k)) in (int, float) and 0 <= mark[k] <= 8192 for k in ('x','y'))):
                    marks.append({k:mark[k] for k in ('text','x','y')})
            prepared.append((pixels, dict(state=state, phase=phase, column_time=stamp,
                origin='existing_phase_capture' if frame.get('origin')=='existing_phase_capture' else 'native_pointer_capture',
                clip_css=list(rect), pointer_css=list(point), marks=marks,
                rgb_sha256=hashlib.sha256(pixels.tobytes()).hexdigest())))
        if not prepared:
            return None
        original = image_path.read_bytes()
        with Image.open(BytesIO(original)) as chart:
            width = max(chart.width, sum(p.width for p, _ in prepared))
            height = chart.height + max(p.height for p, _ in prepared)
            if chart.format != 'PNG' or width * height > 8_000_000:
                return None
            with Image.new('RGB', (width, height), (10, 13, 18)) as sheet:
                sheet.paste(chart, (0, 0))
                left = 0
                for pixels, item in prepared:
                    sheet.paste(pixels, (left, chart.height))
                    item['panel_xywh'] = [left, chart.height, pixels.width, pixels.height]
                    left += pixels.width
                with BytesIO() as output:
                    sheet.save(output, format='PNG', compress_level=1)
                    if output.tell() > MAX_IMAGE:
                        return None
                    # Finish encoding before replacing the original private evidence.
                    with tempfile.NamedTemporaryFile(dir=image_path.parent, delete=False) as tmp:
                        temp_path = Path(tmp.name)
                        try:
                            tmp.write(output.getbuffer())
                            tmp.close()
                            temp_path.replace(image_path)
                        finally:
                            temp_path.unlink(missing_ok=True)
            return dict(original_png_sha256=hashlib.sha256(original).hexdigest(),
                        original_xywh=[0, 0, chart.width, chart.height], frames=[m for _, m in prepared])
    except (OSError, ValueError, TypeError, KeyError, Image.DecompressionBombError):
        # Supplemental frames must not hide the original failure or prevent its receipt.
        return None
    finally:
        for pixels, _ in prepared:
            pixels.close()


def _measure_detail(detail):
    if not isinstance(detail,dict):
        return None
    reason = detail.get('reason')
    if reason in ('native_price_not_printed','box_bound_precision_missing','native_step_invalid',
                  'price_not_on_native_grid','box_not_within_native_bin','prominent_bin_amount_missing',
                  'maximum_price_not_confirmed','single_bin_amount_uncorroborated'):
        return {'reason':reason}
    if reason not in ('right_edge_inactive','label_missing','number_missing','conflicting_values'):
        return None
    labels = ('box','leader','reference')
    result = {'reason':detail['reason']}
    if detail.get('field') in labels:
        result['field'] = detail['field']
    for kind in ('label_counts','reading_counts'):
        counts = detail.get(kind)
        if isinstance(counts,dict):
            result[kind] = {k:counts[k] for k in labels if type(counts.get(k)) is int and 0<=counts[k]<=220}
    return result


def partial_record(job, overview, hovers, stages, error, image_path, *, identity=None):
    """Keep validated public market fields and the failing step. A partial cannot authorize analysis."""
    from modern_map_overview import _FIELDS
    allowed = (*_FIELDS,'source_time','sidebar_levels','missing_fields','ambiguous_fields',
               'display_values','parsed_values')
    typed = {k: overview[k] for k in allowed if k in overview}
    symbol, model, tf = _dimensions(identity)
    dims = {'symbol':symbol,'heatmap_model':model,'timeframe':tf,'mode':'Coin'}
    safe = re.compile(r'[a-zA-Z0-9_]{1,100}\Z')
    failed = [row for row in stages if row.get('status')=='failed']
    last = failed[-1] if failed else {}
    condition = next((token for token in (getattr(error,'basic_reason',None),last.get('condition'),getattr(error,'reason',None),getattr(error,'code',None),
                                         type(error).__name__) if isinstance(token,str) and safe.fullmatch(token)), 'reader_failed')
    failure = {k:last[k] for k in ('name','missing','elapsed_ms') if k in last}
    for key in ('expected','received'):
        if key in last:
            failure[key]=_comparison_operand(last[key])
    failure['condition'] = condition
    from model1_execution import CODES
    for attr in ('first_failure_code', 'secondary_guard_code'):
        code = getattr(error, attr, None)
        if code in CODES:
            failure[attr] = code
    detail = _measure_detail(last.get('details'))
    if detail is not None:
        failure['details'] = detail
    # Every event comes from the reader's market-only projection. Do not store page text or exceptions.
    rows = [{k:event[k] for k in ('source','rows','counts','raw_step') if k in event} for event in hovers]
    return dict(run_id=job,status='partial',identity=dims,overview=typed,hover=rows,failure=failure,
                **_observation_receipts(stages),
                source_time=overview.get('source_time'),image_sha256=(hashlib.sha256(image_path.read_bytes()).hexdigest()
                if image_path.is_file() else None))


def _json(path, limit=MAX_RECORD):
    with path.open('rb') as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError('measured_record_size')
    return json.loads(data)


def _dimensions(identity):
    from modern_map_basic_numbers import basic_target
    if identity is None:
        identity = ('BTC', 1, '12H')  # legacy callers with a BTC checkpoint
    if isinstance(identity, dict):
        identity = (identity.get('symbol'), identity.get('heatmap_model'), identity.get('timeframe'))
    if not isinstance(identity, tuple) or len(identity) != 3 or not basic_target(*identity):
        raise ValueError('measured_record_identity')
    return identity


def _identity(source, job, digest, identity):
    from modern_map_basic_numbers import basic_source_url
    symbol, model, tf = _dimensions(identity)
    snap = source['snapshot']
    if (source.get('run_id') != job or source.get('image_sha256') != digest
            or _dimensions(snap) != (symbol, model, tf) or snap.get('mode') != 'Coin'
            or snap.get('source_url') != basic_source_url(symbol, model)):
        raise ValueError('measured_record_identity')


class CheckpointStore:
    def __init__(self, job_store, job, symbol='BTC', model=1, tf='12H', *, started_at=None):
        self.job_store, self.job = job_store, job
        self.identity = _dimensions((symbol, model, tf))
        self.started_at = started_at

    def read(self):
        with self.job_store.connect() as connection:
            row = connection.execute("""SELECT e.diagnostic->'measured_btc_v1' AS checkpoint,e.image_png
                FROM public.ai_collection_bridge_evidence e
                JOIN public.ai_collection_bridge_jobs j ON j.id=e.job_id
                WHERE e.job_id=%s AND j.symbol=%s AND j.heatmap_model=%s AND j.timeframe=%s
                  AND e.image_png IS NOT NULL
                  AND e.diagnostic ? 'measured_btc_v1'""",(self.job,*self.identity)).fetchone()
        if not row: return None
        return row['checkpoint'],bytes(row['image_png'])

    def commit(self, action, root):
        """Acknowledge verified source or partial evidence only after the database commit."""
        with self.job_store.connect() as connection:
            job = connection.execute("""SELECT id, fixed_cycle_id FROM public.ai_collection_bridge_jobs WHERE id=%s
                AND status='running' AND symbol=%s AND heatmap_model=%s AND timeframe=%s
                AND (%s::timestamptz IS NULL OR started_at=%s)
                FOR UPDATE""",(self.job,*self.identity,self.started_at,self.started_at)).fetchone()
            if not job:
                raise ValueError('measured_job_not_active')
            row = connection.execute("""SELECT diagnostic->'measured_btc_v1' AS checkpoint
                FROM public.ai_collection_bridge_evidence WHERE job_id=%s FOR UPDATE""",(self.job,)).fetchone()
            previous = row and row['checkpoint']
            if action == b'P':
                if previous: return
                partial = _json(root/'measured-partial.json')
                image = (root/'image.png').read_bytes() if (root/'image.png').is_file() else None
                digest = hashlib.sha256(image).hexdigest() if image is not None else None
                if (partial.get('run_id') != self.job or partial.get('status') != 'partial' or
                        not isinstance(partial.get('identity'),dict) or partial['identity'].get('mode') != 'Coin' or
                        _dimensions(partial['identity']) != self.identity or
                        partial.get('image_sha256') != digest or image is not None and
                        (len(image)>MAX_IMAGE or not image.startswith(b'\x89PNG\r\n\x1a\n'))):
                    raise ValueError('measured_partial_identity')
                # Retain the first usable partial for this job. A checked full
                # source can supersede it; a later partial cannot alter either.
                connection.execute("""INSERT INTO public.ai_collection_bridge_evidence AS e(job_id,image_png,diagnostic)
                    VALUES (%s,%s,%s::jsonb) ON CONFLICT(job_id) DO UPDATE SET image_png=EXCLUDED.image_png,
                    diagnostic=e.diagnostic || EXCLUDED.diagnostic WHERE NOT
                    (e.diagnostic ?| ARRAY['measured_btc_v1','measured_btc_partial_v1'])""",
                    (self.job,image,json.dumps({PARTIAL:partial},allow_nan=False)))
                return
            if action in (b'S',b'U'):
                source = _json(root/(SOURCE if action == b'S' else UPGRADE))
                image = (root/'image.png').read_bytes()
                if len(image)>MAX_IMAGE or not image.startswith(b'\x89PNG\r\n\x1a\n'):
                    raise ValueError('measured_record_image')
                digest = hashlib.sha256(image).hexdigest()
                _identity(source,self.job,digest,self.identity)
                from modern_map_task import numeric_result, same_basic_with_enrichment
                restored=previous is not None and previous.get('source')==source
                numeric_result(source['snapshot'],self.job,image,restored=restored,
                               require_fresh_evidence=not restored and job.get('fixed_cycle_id') is not None)
                if restored:
                    return
                if action == b'U':
                    if not previous or not same_basic_with_enrichment(previous['source']['snapshot'],source['snapshot']):
                        raise ValueError('measured_source_changed')
                elif previous:
                    raise ValueError('measured_source_changed')
                connection.execute("""INSERT INTO public.ai_collection_bridge_evidence(job_id,image_png,diagnostic)
                    VALUES(%s,%s,%s::jsonb) ON CONFLICT(job_id) DO UPDATE SET image_png=EXCLUDED.image_png,
                    diagnostic=ai_collection_bridge_evidence.diagnostic || EXCLUDED.diagnostic""",
                    (self.job,image,json.dumps({KEY:{'source':source}},allow_nan=False)))
                return
            raise ValueError('measured_checkpoint_action')


def restore(root, job, entry, *, identity=None):
    if entry is None:
        return False
    from modern_map_task import _write_once
    record, image = entry
    digest = hashlib.sha256(image).hexdigest()
    source = record['source']
    _identity(source,job,digest,identity)
    (root/'image.png').write_bytes(image)
    _write_once(root/SOURCE,source)
    return True


class CheckpointChannel:
    def __init__(self, store, root):
        self.store, self.root = store, root
        self.channel,self.child = socket.socketpair()
        self.channel.setblocking(False)
        self.restored = False
        self.failed = None

    async def serve(self):
        loop = asyncio.get_running_loop()
        while action := await loop.sock_recv(self.channel,1):
            try:
                await asyncio.to_thread(self.store.commit,action,self.root)
            except Exception:
                self.failed = action
                await loop.sock_sendall(self.channel,b'E')
                return
            await loop.sock_sendall(self.channel,b'Y')

    def attach(self, env, pass_fds):
        if self.restored or not pass_fds:
            from session_runtime import WORKER_ENV
            for key in set(env)-WORKER_ENV:
                del env[key]
        for key in ('OPENAI_API_KEY','OPENAI_MARKET_SCANNER_MODEL'):
            env.pop(key,None)
        fd = self.child.fileno()
        env[FD] = str(fd)
        return (*pass_fds,fd)


@asynccontextmanager
async def workspace(job,tf,model,symbol,store_factory,enabled):
    with tempfile.TemporaryDirectory(prefix='collection-model1-') as tmp:
        from modern_map_basic_numbers import basic_target
        if not enabled or not basic_target(symbol,model,tf):
            yield tmp,None
            return
        store = CheckpointStore(store_factory(os.getenv('DATABASE_URL','')),job,symbol,model,tf)
        channel = CheckpointChannel(store,Path(tmp))
        task = None
        try:
            channel.restored = restore(Path(tmp),job,await asyncio.to_thread(store.read),identity=store.identity)
            task = asyncio.create_task(channel.serve())
            yield tmp,channel
        finally:
            channel.child.close()
            if task:
                await task
            channel.channel.close()
            # If acknowledging a known local snapshot failed, make one
            # idempotent save before the private working directory is released.
            if channel.failed in (b'P',b'S',b'U'):
                await asyncio.to_thread(store.commit,channel.failed,Path(tmp))


@contextmanager
def acknowledgements():
    raw = os.environ.pop(FD,None)
    if raw is None:
        yield lambda _: None
        return
    from model1_execution import StageFailure
    with socket.socket(fileno=int(raw)) as channel:
        channel.set_inheritable(False)
        channel.settimeout(20)
        def acknowledge(kind):
            try:
                channel.sendall(kind)
                accepted = channel.recv(1) == b'Y'
            except OSError:
                accepted = False
            if not accepted:
                raise StageFailure('evidence_store_failed')
        yield acknowledge
