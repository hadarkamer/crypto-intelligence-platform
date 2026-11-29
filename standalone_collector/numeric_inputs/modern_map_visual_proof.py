"""Independently bind a displayed decimal price to its painted line on one verified chart."""
from hashlib import sha256
from itertools import groupby
from math import ceil, floor, isfinite
import re

from modern_map_axis import MAX_TAG_RESIDUAL, _matches_stroke, _stroke_transmission
from modern_map_axis_ocr import TIMEOUT, _ocr_marks, _tag_ink
from modern_map_cells import _percent
from modern_map_evidence import PRICE, number, sample_groups
from model1_execution import StageFailure


def _price(text):
    return isinstance(text, str) and len(text) <= 40 and re.fullmatch(PRICE, text)


def _geometries(frame, box, bounds, receipt):
    left, top, right, bottom = bounds
    end = min(box[0] + box[2], frame.width)
    if (frame.mode != 'RGB' or not 0 <= left < right < end or end-right < 14
            or not 0 <= top < bottom < frame.height or list(bounds) != receipt.get('plot_rect')):
        return []
    geometries = []
    for band in receipt.get('tag_bands', []):
        low,high = band
        if top+2 <= low < high <= bottom-2:
            candidate = _native_band(frame,right,end,low,high)
            if candidate:
                geometries.append(candidate)
    return geometries


def _geometry(frame,box,bounds,receipt):
    found = _geometries(frame,box,bounds,receipt)
    return found[0] if len(found)==1 else None


def _native_band(frame,right,end,low,high):
    source = _tag_ink(frame, right, end, (low, high))
    if not source:
        return None
    rect, cropped, ink, rectangular = source
    if (not rectangular or min(ink[:2]) <= 0 or
            ink[2] >= cropped.width or ink[3] >= cropped.height):
        return None
    return low, high, rect, ink


def _ticks(receipt, geometry, bounds):
    _, top, _, bottom = bounds
    ticks = {}
    occluded = {(m['text'], m['y']) for m in receipt.get('occluded_ticks', [])}
    marks = receipt.get('ticks') or receipt.get('ocr_marks') or receipt.get('direct_marks', [])
    for item in marks:
        text, y = item['text'], item['y']
        if ((text, y) in occluded or any(lo-1 <= y <= hi+1 for lo,hi in receipt.get('tag_bands',[]))
                or not top <= y <= bottom
                or not isfinite(y) or not _price(text)):
            continue
        price = float(number(text)[0])
        if price in ticks and abs(ticks[price]-y) > 2:
            return None
        ticks[price] = y
    if len(ticks) < 4:
        return None
    lo, hi = min(ticks), max(ticks)
    if ticks[lo]-ticks[hi] < (bottom-top)*.60:
        return None
    slope = (ticks[hi]-ticks[lo])/(hi-lo)

    def where(price):
        return ticks[lo]+(price-lo)*slope

    residual = max(abs(where(price)-y) for price, y in ticks.items())
    if residual > 1.6:
        return None
    return lo, hi, where, residual


def eligible(frame, box, bounds, receipt):
    """Only spend for a complete, independently checkable price rail and chart."""
    found = _geometries(frame, box, bounds, receipt)
    return bool(not receipt.get('visual_preparation_error') and found and _ticks(receipt,found[0],bounds))


def prepare_visual_receipt(frame,box,bounds,receipt,*,timeout,cache):
    """One exceptional rail decode when multiple intact badges stopped the original read before OCR."""
    if (receipt.get('condition') != 'tag_missing_or_ambiguous' or receipt.get('ocr_calls')
            or receipt.get('ocr_marks') or len(_geometries(frame,box,bounds,receipt)) < 2):
        return receipt
    _,top,right,bottom = bounds
    end = min(frame.width,box[0]+box[2])
    if timeout <= 0 or end-right > 150 or bottom-top > 4096:
        return receipt
    strip = frame.crop((right+1,top,end,bottom+1)).convert('L')
    key = strip.size,sha256(strip.tobytes()).digest()
    updated = dict(receipt)
    metrics = {}
    if cache is not None and key in cache:
        words,error = cache[key]
        updated['ocr_cache_hit'] = True
    else:
        words,error = _ocr_marks(strip,min(timeout,TIMEOUT),metrics)
        if cache is not None:
            cache[key] = words,error
    for name in ('ocr_calls','ocr_elapsed_ms'):
        updated[name] = updated.get(name,0)+metrics.get(name,0)
    if error:
        updated['visual_preparation_error'] = error
        return updated
    updated['ocr_marks'] = [dict(text=text,x=right+1+x,y=top+y) for text,x,y in (w.mark for w in words)]
    return updated


def _periodic_span(pixels, xs, y, base):
    runs = [(color, sum(1 for _ in span)) for color, span in
            groupby(pixels[x, y] for x in xs)]
    colors = {c for c, _ in runs}
    if len(runs) < 6 or base not in colors or len(colors) != 2:
        return None
    ink = (colors - {base}).pop()
    if max(abs(a-b) for a,b in zip(ink,base)) <= 32:
        return None
    dash = runs[1][1]
    if (dash < 2 or max(runs[0][1],runs[-1][1]) > dash
            or any(length != dash for _, length in runs[1:-1])):
        return None
    start = xs[0]+runs[0][1]+(dash if runs[1][0] != ink else 0)
    return (dash, start % (2*dash)), ink


def _line_on_side(frame, left, right, y, side):
    """Learn a translucent stroke on one side; verify it independently out to the rail."""
    pixels = frame.load()
    width = right-left
    split = left + width*3//4

    def backing(x):
        near = pixels[x, y+side]
        return near if near == pixels[x, y+2*side] else None

    paint = {}
    signature = None
    covered = 0
    for base, xs in groupby(range(left, split), key=backing):
        xs = list(xs)
        if base is None or len(xs) < 12:
            continue
        pattern = _periodic_span(pixels, xs, y, base)
        if not pattern:
            continue
        cadence, ink = pattern
        if ((signature is not None and cadence != signature) or
                (base in paint and ink != paint[base])):
            return None
        paint[base] = ink
        signature = cadence
        covered += len(xs)
    if covered*4 < (split-left)*3:
        return None
    transmission = _stroke_transmission(paint)
    if not transmission:
        return None
    dash, phase = signature

    # Verify the complete width, including previously unseen colours and the last
    # complete dash. Skip only genuinely irregular candle/heat boundaries; a
    # fairly constant candle edge cannot masquerade as a translucent dashed line.
    # A partial cell/group is never counted as verified.
    good = []
    start = left+(phase-left) % (2*dash)
    last = right-2*dash
    for x in range(start, last+1, 2*dash):
        bases = [backing(i) for i in range(x, x+2*dash)]
        if any(v is None for v in bases):
            good.append(False)
            continue
        ink_ok = all(pixels[x+i, y] != bases[i] and
                     _matches_stroke(bases[i], pixels[x+i,y], paint, transmission)
                     for i in range(dash))
        gaps_ok = all(pixels[x+i, y] == bases[i] for i in range(dash,2*dash))
        good.append(ink_ok and gaps_ok)
    if len(good) < 8 or not good[-1]:
        return None
    # Guard every quarter separately. A complete terminal region of unrelated
    # texture must not pass just because the left side of the chart is clean.
    for quarter in range(4):
        part = good[quarter*len(good)//4:(quarter+1)*len(good)//4]
        if sum(part)*4 < len(part)*3:
            return None
    return dict(row=y, dash_width=dash, verified_periods=sum(good), full_periods=len(good))


def _physical_line(frame, bounds, center):
    left, top, right, bottom = bounds
    rows = []
    # Half pixels arise from an even-height badge. Never pick an unrelated
    # horizontal line simply because it makes a price fit.
    for y in range(ceil(center-.5),floor(center+.5)+1):
        if y-2 < top or y+2 > bottom:
            continue
        for side in (-1, 1):
            proof = _line_on_side(frame,left,right-2,y,side)
            if proof:
                rows.append(proof)
                break
    return rows[0] if len(rows)==1 else None


def _sidebar_interval(rows):
    if not isinstance(rows,list) or not 2 <= len(rows) <= 1600:
        return None
    lows, highs = [], []
    above = below = False
    try:
        for row in rows:
            price, price_half = number(row['raw_price'])
            pct, pct_half = _percent(row['raw_distance_pct'],signed=True)
            if price <= price_half or 100+pct <= pct_half:
                return None
            lows.append(100*(price-price_half)/(100+pct+pct_half))
            highs.append(100*(price+price_half)/(100+pct-pct_half))
            above |= pct > pct_half
            below |= pct < -pct_half
    except (KeyError, TypeError, StageFailure):
        return None
    interval = max(lows), min(highs)
    return interval if above and below and interval[0] <= interval[1] else None


def _stable_levels(frame,bounds,where,printed,interval,sidebar,model,price_step):
    """An unprinted fraction may not change a source row's side or any significant price bin."""
    if type(model) is not int or model not in (1,2,3) or not _price(price_step) or not sidebar:
        return False
    anchor = number(sidebar[0]['raw_price'])[0]
    step = number(price_step)[0]
    if step <= 0:
        return False
    low, high = min(printed,interval[0]), max(printed,interval[1])
    for row in sidebar:
        val,half = number(row['raw_price'])
        if val-half <= high and val+half >= low:
            return False
    # Side/group membership can change only on crossing a grid centre. Check
    # every such point and all open intervals using the original sampling code.
    first, last = ceil((low-anchor)/step), floor((high-anchor)/step)
    if last-first > 3:
        return False
    points = sorted({low,high,*(anchor+i*step for i in range(first,last+1))})
    probes = points + [(a+b)/2 for a,b in zip(points,points[1:])]
    signature = None
    try:
        for p in probes:
            _,groups = sample_groups(frame,bounds,model,float(anchor),float(step),where,float(p),audit={})
            bins = [(colour,tuple((r['price'],r['side']) for r in rows)) for colour,rows in groups]
            if signature is not None and bins != signature:
                return False
            signature = bins
    except StageFailure:
        return False
    return True


def _glyph_digest(frame, geometry):
    # Hash every original RGB pixel of the whole glyph rectangle, before
    # quantization. The surrounding margin/badge must exist in this phase too.
    _,_,rect,ink = geometry
    left,top,right,bottom = ink
    crop = frame.crop((rect[0]+left,rect[1]+top,rect[0]+right,rect[1]+bottom))
    return (crop.size,sha256(crop.tobytes()).hexdigest())


def glyph_template(frame,box,bounds,receipt,raw,*,tag_band=None):
    """The caller stores this only after a fully attested phase in the same epoch and job."""
    possible = _geometries(frame,box,bounds,receipt)
    matched = [g for g in possible if tag_band is None or list(g[:2])==list(tag_band)]
    geometry = matched[0] if len(matched)==1 else None
    if not geometry or not _price(raw):
        return None
    return {'source_glyph':_glyph_digest(frame,geometry),'raw':raw}


def _certify(frame, box, bounds, receipt, raw, *, reference, sidebar_levels, audit, model, price_step, roles=None, clip=None, template=None, checked_rail=False):
    def fail(code):
        audit['condition'] = code
        return None

    geometries = _geometries(frame,box,bounds,receipt)
    if roles is not None:
        tag_y = roles.get('tag_y')
        if (roles.get('witness') not in ('line_to_tag','fixed_tag_and_moving_cursor')
                or type(tag_y) is not int or not 0 <= tag_y <= 1000 or not clip):
            return fail('visual_witness_missing')
        x,y,w,h = clip
        nominated = [g for g in geometries if x<=g[2][0]<g[2][2]<=x+w and y<=g[0]<=g[1]<y+h
                     and g[0]<=y+(h-1)*tag_y/1000<=g[1]]
    elif template is not None:
        nominated = [g for g in geometries if _glyph_digest(frame,g)==template.get('source_glyph')]
    else:
        nominated = geometries
    if len(nominated)!=1:
        return fail('visual_witness_wrong_location')
    geometry = nominated[0]
    if any(_physical_line(frame,bounds,(g[0]+g[1])/2) for g in geometries if g!=geometry):
        return fail('visual_competing_price_lines')
    scale = _ticks(receipt,geometry,bounds)
    if not scale or not _price(raw):
        return fail('visual_rail_or_scale_unverified')
    lo, hi, where, tick_error = scale
    t, b, rect, ink = geometry
    center = (t+b)/2
    value, half = number(raw)
    if not lo < float(value) < hi:
        return fail('visual_price_outside_axis')
    explicit = False
    authoritative = raw
    if reference is not None:
        if not _price(reference):
            audit['visual_evidence_unavailable'] = True
            return fail('visual_direct_reference_conflict')
        direct, quantum_half = number(reference)
        if direct != value and abs(direct-value)+min(half,quantum_half) >= max(half,quantum_half):
            return fail('visual_direct_reference_conflict')
        explicit = quantum_half <= half
        if explicit:
            authoritative = reference

    # A competing direct mark may actually be a cursor label or a clipped
    # fixed tick. The caller must first establish that independently; an AI
    # assertion does not release this conflict.
    cleared = {(m['text'],m['x'],m['y']) for m in receipt.get('pointer_evidence',[])
               if m.get('reason') in ('absent_on_pointer_off_axis','different_label_on_pointer_off_axis',
                                      'blank_pointer_row_adjacent_to_tick','blank_pointer_row_adjacent_to_tag')}
    for m in receipt.get('direct_marks',[]):
        if (t-1 <= m['y'] <= b+1 and (m['text'],m['x'],m['y']) not in cleared
                and _price(m['text']) and number(m['text'])[0] != value):
            return fail('visual_native_label_conflict')

    marks = [m['text'] for m in receipt.get('ocr_marks',[]) if
             rect[0]+ink[0] <= m['x'] <= rect[0]+ink[2] and
             rect[1]+ink[1] <= m['y'] <= rect[1]+ink[3] and _price(m['text'])]
    inside = [number(m) for m in marks]
    precision = (value,half)
    exact_ink = inside == [precision] and (len(geometries)>1 or receipt.get('reference_candidates') in (None, [], [raw], marks))
    interval = _sidebar_interval(sidebar_levels)
    vmin, vmax = value-half, value+half
    if not exact_ink:
        # A different visual reading still needs source corroboration of its
        # numerical value AND displayed quantum. Never manufacture digits.
        bounded = interval and vmin < interval[0] <= interval[1] < vmax
        if roles is None or not any(h == half for _, h in inside) or not (explicit or bounded):
            return fail('visual_transcription_unconfirmed')
    if template is not None and (not exact_ink or raw != template.get('raw')
                                 or _glyph_digest(frame,geometry) != template.get('source_glyph')):
        return fail('visual_fresh_glyph_disagrees')
    line = _physical_line(frame,bounds,center)
    actual, actual_half = number(authoritative)
    if line:
        audit.update(line)
        pixel_y = line['row']
    elif explicit and exact_ink and abs(where(float(actual))-center) <= MAX_TAG_RESIDUAL:
        # The source names its own price. A changed stroke style need not
        # erase this stronger same-observation witness. No line proof claimed.
        audit['source_witness'] = 'explicit_reference_and_painted_tag'
        pixel_y = center
    elif checked_rail and exact_ink:
        # The native reader's two-sided dash test also covers strokes with
        # irregular neighbouring backgrounds. Use only the certified source
        # coordinates, including every unoccluded word and any direct marks.
        from modern_map_axis import axis_scale
        marks = [(m['text'],m['x'],m['y']) for m in receipt['ticks']]
        stroke_audit = {}
        corroborated = axis_scale(frame,box,bounds,marks,reference=reference,
                                  sidebar_levels=sidebar_levels,audit=stroke_audit)
        if corroborated is None or number(corroborated[0])!=number(authoritative):
            return fail('visual_stroke_unconfirmed')
        audit['source_witness'] = 'native_dash_and_verified_rail'
        pixel_y = center
    else:
        audit['visual_evidence_unavailable'] = True
        return fail('visual_stroke_unconfirmed')
    if interval and (actual+actual_half <= interval[0] or actual-actual_half >= interval[1]):
        if explicit:
            audit['precision_unavailable'] = True
        return fail('visual_sidebar_reference_conflict')
    if max(abs(where(float(actual))-center), abs(where(float(actual))-pixel_y)) > MAX_TAG_RESIDUAL:
        # The sheet promises the *printed* reference. Require independent,
        # blind agreement about its glyphs and a possible same-observation
        # reference whose native raster cell intersects that displayed bin.
        # Do not substitute such a latent number in the price or derived data.
        if not exact_ink or not interval or tick_error > .5:
            audit['precision_unavailable'] = True
            return fail('visual_unconfirmed_display_precision')
        pmin = max(actual-actual_half,interval[0])
        pmax = min(actual+actual_half,interval[1])
        if (pmin >= pmax or max(where(float(pmax)),pixel_y-.5) >=
                min(where(float(pmin)),pixel_y+.5)):
            audit['precision_unavailable'] = True
            return fail('visual_display_bin_misses_line')
        if not _stable_levels(frame,bounds,where,actual,interval,sidebar_levels,model,price_step):
            audit['precision_unavailable'] = True
            return fail('visual_price_precision_affects_rows')
        audit['stable_source_levels'] = len(sidebar_levels)
        audit['printed_interval_proof'] = [str(pmin),str(pmax)]
        if not explicit and roles is None and template is None:
            return fail('visual_unconfirmed_display_precision')
    if (not explicit and roles is None and template is None and
            receipt.get('tag_refinement',{}).get('status') not in (None,'read')):
        return fail('visual_native_word_uncertain')
    audit.update(condition='verified',reference=authoritative,printed_reference=raw,tag_band=[t,b],
                 display_precision=str(2*half))
    return authoritative, where


def local_proof(frame,box,bounds,receipt,*,reference=None,sidebar_levels=None,model=None,price_step=None,audit=None):
    candidates = receipt.get('reference_candidates',[])
    raw = candidates[0] if len(candidates)==1 else None
    return _certify(frame,box,bounds,receipt,raw,reference=reference,sidebar_levels=sidebar_levels,
                    model=model,price_step=price_step,audit={} if audit is None else audit)


def adjudicate(frame,box,bounds,receipt,roles,*,clip,reference=None,sidebar_levels=None,model=None,price_step=None,audit=None):
    """Check the nominated source glyphs, geometry and displayed precision before deriving anything."""
    if not isinstance(roles,dict) or roles.get('status','assigned') != 'assigned':
        return None
    return _certify(frame,box,bounds,receipt,roles.get('fixed_tag'),reference=reference,
                    sidebar_levels=sidebar_levels,model=model,price_step=price_step,audit={} if audit is None else audit,roles=roles,clip=clip)


def recheck_template(frame,box,bounds,receipt,template,*,reference=None,sidebar_levels=None,
                     model=None,price_step=None,audit=None):
    """Read the closing tag anew, establish unchanged lettering, and prove the entire axis again."""
    candidates = receipt.get('reference_candidates',[])
    raw = candidates[0] if len(candidates)==1 else None
    if not isinstance(template,dict):
        return None
    if raw is None:
        # Several labels may be present again after the timestamp is read.
        # Select the independently matching native ink and read its fresh word.
        matches = [g for g in _geometries(frame,box,bounds,receipt)
                   if _glyph_digest(frame,g)==template.get('source_glyph')]
        if len(matches)==1:
            t,b,_,_ = matches[0]
            words = [m['text'] for m in receipt.get('ocr_marks',[]) if t <= m['y'] <= b]
            raw = words[0] if len(words)==1 else None
    return _certify(frame,box,bounds,receipt,raw,reference=reference,sidebar_levels=sidebar_levels,
                    template=template,model=model,price_step=price_step,audit={} if audit is None else audit)


def certify_axis(frame,box,bounds,receipt,roles,*,clip,reference=None,sidebar_levels=None,
                 model=None,price_step=None,audit=None,timeout=TIMEOUT,cache=None):
    """Bind the provider's nominated anchors to complete native words and certify the fresh chart."""
    from modern_map_visual_axis import native_rail
    audit={} if audit is None else audit
    rail=native_rail(frame,box,bounds,receipt,roles,clip=clip,timeout=timeout,cache=cache,audit=audit)
    if rail is None:
        return None
    source,tag=rail
    return _certify(frame,box,bounds,source,tag['text'],reference=reference,sidebar_levels=sidebar_levels,
                    model=model,price_step=price_step,audit=audit,roles={'witness':'line_to_tag','tag_y':tag['y']},clip=clip,checked_rail=True)
