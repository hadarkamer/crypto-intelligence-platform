"""Calibrate the right edge from numerical axis labels and the printed last-price tag."""
from itertools import groupby
import re

from modern_map_evidence import PRICE, number, sample_groups, verified_member
from model1_execution import StageFailure

MAX_TAG_RESIDUAL = 2.2


def axis_marks(page,box,prior,current):
    from modern_map_tooltip import _DOM
    dom=page.evaluate(_DOM,list(box))
    def painted(marks):
        return {(v[0],round(v[1]),round(v[4])) for v in marks
                if len(v)>4 and re.fullmatch(PRICE,v[0])}
    # Moving the cursor changes crosshair values. Only stable axis labels
    # from both positions may supplement the pointer-off DOM observations.
    return [*dom,*sorted(painted(prior) & painted(current))]


def _printed_reference_interval(raw, rows):
    """Bound the same-map reference using signed, rounded sidebar price/distance pairs."""
    from modern_map_cells import _percent
    if not isinstance(rows, list) or not 2 <= len(rows) <= 1600:
        return None
    printed, half_unit = number(raw)
    interval_low, interval_high = None, None
    above = below = False
    try:
        for row in rows:
            price, price_half = number(row['raw_price'])
            percent, percent_half = _percent(row['raw_distance_pct'], signed=True)
            if price <= price_half or 100 + percent <= percent_half:
                return None
            lower = 100*(price-price_half)/(100+percent+percent_half)
            upper = 100*(price+price_half)/(100+percent-percent_half)
            interval_low = lower if interval_low is None else max(interval_low, lower)
            interval_high = upper if interval_high is None else min(interval_high, upper)
            above |= percent > percent_half
            below |= percent < -percent_half
    except (KeyError, TypeError, StageFailure):
        return None
    if (above and below and printed-half_unit < interval_low <= interval_high < printed+half_unit):
        return interval_low, interval_high
    return None


def _band_edge_dashes(image, left, right, y):
    """Prove an overlaid dash pattern when the reference runs along a heat band edge."""
    pixels = image.load()
    width = right - left
    for side in (-1, 1):
        def backgrounds(x):
            near = pixels[x, y + side]
            far = pixels[x, y - side]
            if near == pixels[x, y + 2 * side] and far == pixels[x, y - 2 * side]:
                return near, far
            return None

        signature = None
        paint = {}
        covered = edge = 0
        quarters = set()
        for palette, xs in groupby(range(left, right), key=backgrounds):
            xs = list(xs)
            if palette is None or len(xs) < 12:
                continue
            base, other = palette
            lengths = [(color, sum(1 for _ in span)) for color, span in
                       groupby(pixels[x, y] for x in xs)]
            if len(lengths) < 6:
                continue
            colors = {color for color, _ in lengths}
            if len(colors) != 2 or base not in colors:
                continue
            ink = (colors - {base}).pop()
            if max(abs(a - b) for a, b in zip(ink, base)) <= 32:
                continue
            # Both partial end runs must fit the same globally phased, equal
            # dash/gap cadence as the full runs between them. Learn its width.
            dash = lengths[1][1]
            first = xs[0] + lengths[0][1]
            phase = (first if lengths[1][0] == ink else first + dash) % (2 * dash)
            if (dash < 2 or max(lengths[0][1], lengths[-1][1]) > dash
                    or any(length != dash for _, length in lengths[1:-1])
                    or (signature is not None and signature != (dash, phase))
                    or (base in paint and paint[base] != ink)):
                break
            signature = dash, phase
            paint[base] = ink
            covered += len(xs)
            if base != other:
                edge += len(xs)
            quarters.update((x - left) * 4 // width for x in xs)
        else:
            if covered * 4 < width * 3 or edge * 2 < width or len(quarters) != 4:
                continue
            # One translucent stroke must explain the colors on different
            # heatmap plateaus. A solid, repeating texture is insufficient.
            transmission = _stroke_transmission(paint)
            if transmission:
                dash, phase = signature
                # Check the last complete dash next to the price rail even if
                # candles break the long flat plateaus in the final columns.
                start = right - 1 - (right - 1 - phase) % (2 * dash)
                if start + dash >= right:
                    start -= 2 * dash
                if (start >= left and pixels[start + dash, y] == pixels[start + dash, y + side]
                        and all(_matches_stroke(pixels[x, y+side], pixels[x, y], paint, transmission)
                                for x in range(start, start + dash))):
                    return True
    return False


def _stroke_transmission(paint):
    pairs = list(paint.items())
    low, high = 0.0, 1.0
    varied = False
    for i, (base, ink) in enumerate(pairs):
        for previous, prior_ink in pairs[:i]:
            for a, b, c, d in zip(base, previous, ink, prior_ink):
                source_delta = a - b
                stroke_delta = c - d
                if not source_delta:
                    if abs(stroke_delta) > 1:
                        return False
                    continue
                # Canvas writes an 8-bit color. The difference of two rounded
                # samples has at most one native unit of uncertainty.
                ends = ((stroke_delta - 1) / source_delta, (stroke_delta + 1) / source_delta)
                low, high = max(low, min(ends)), min(high, max(ends))
                varied |= abs(source_delta) > 32 and abs(stroke_delta) > 1
                if low > high:
                    return False
    if not varied or low <= 0 or high >= 1:
        return False
    # The shared intercept must be a physically possible RGB overlay color.
    for channel in range(3):
        for base, ink in pairs:
            if base[channel]:
                high = min(high, (ink[channel] + 0.5) / base[channel])
            if base[channel] < 255:
                high = min(high, (255.5 - ink[channel]) / (255 - base[channel]))
    return (low, high) if low <= high else None


def _matches_stroke(base, ink, paint, transmission):
    # The inferred tint must extend to the rail through the different colors
    # under the final dash. Allow two 8-bit units for the two raster blends.
    low, high = transmission
    for previous, prior_ink in paint.items():
        for a, b, c, d in zip(base, previous, ink, prior_ink):
            endpoints = (low*(a-b), high*(a-b))
            if not min(endpoints)-2 <= c-d <= max(endpoints)+2:
                return False
    return True


def axis_scale(image,box,bounds,marks,*,reference=None,audit=None,sidebar_levels=None):
    def fail(reason):
        if audit is not None:audit['condition']=reason
        return None
    left,top,right,bottom=bounds
    axis_end=min(image.width,box[0]+box[2])
    if axis_end-right<14:return fail('axis_geometry_invalid')
    # The source renders one light, labelled last-price tag beside its dashed
    # horizontal reference. Require the clean (cursor-off) source pixels.
    def light(y):
        return sum(min(pixel)>178 and max(pixel)-min(pixel)<12 for pixel in
                   (image.getpixel((x,y)) for x in range(right+1,axis_end)))>(axis_end-right)*.35
    runs=[list(rows) for state,rows in groupby(range(top,bottom+1),key=light) if state]
    bands=[r for r in runs if 5<=len(r)<=min(45,(bottom-top)*.15)]
    if audit is not None:
        audit['tag_bands']=[[band[0],band[-1]] for band in bands]
    if len(bands)!=1:return fail('tag_missing_or_ambiguous')
    band=bands[0]
    center=(band[0]+band[-1])/2
    visible=[(raw,float(number(raw)[0]),y) for raw,x,y,*_ in marks if isinstance(raw,str)
             and re.fullmatch(PRICE,raw) and right<x<axis_end and top<=y<=bottom]
    candidates={v:raw for raw,v,y in visible if band[0]-1<=y<=band[-1]+1}
    if audit is not None:
        audit.update(tag_y=center,reference_candidates=list(candidates.values()),
                     ticks=[dict(text=raw,y=y) for raw,_,y in visible if not band[0]-1<=y<=band[-1]+1])
    if len(candidates)>1:return fail('reference_conflict')
    if reference is None and not candidates:return fail('reference_missing')
    if reference is not None:
        # The overview explicitly labels this field "Reference (last price)".
        # Direct ticks plus the reference line can calibrate it without OCR.
        from modern_map_cells import _agree
        if candidates and not _agree(number(reference),number(next(iter(candidates.values())))):
            return fail('reference_conflict')
    raw_last=reference or next(iter(candidates.values()))
    last=float(number(raw_last)[0])
    if audit is not None:audit['reference']=raw_last
    # Repeated identical labels (canvas plus DOM) supply one coordinate.
    ticks={}
    for raw,v,y in visible:
        if v==last or band[0]-1<=y<=band[-1]+1:continue
        if v in ticks and abs(ticks[v]-y)>2:return fail('tick_position_conflict')
        ticks[v]=y
    if len(ticks)<4:return fail('ticks_insufficient')
    lo,hi=min(ticks),max(ticks)
    if not lo<last<hi or ticks[lo]-ticks[hi]<(bottom-top)*.60:return fail('tick_span_insufficient')
    slope=(ticks[hi]-ticks[lo])/(hi-lo)
    def where(price):return ticks[lo]+(price-lo)*slope
    tick_error=max(abs(where(p)-y) for p,y in ticks.items())
    tag_error=abs(where(last)-center)
    if audit is not None:
        audit.update(tick_residual=tick_error,tag_residual=tag_error)
    if tick_error>1.6:return fail('axis_position_conflict')
    interval = None
    if tag_error>MAX_TAG_RESIDUAL:
        # The printed reference can be rounded more coarsely than one screen pixel.
        # Only its independently bounded interval may explain the displacement.
        interval = _printed_reference_interval(raw_last, sidebar_levels) if last in candidates else None
        if interval is None or any(abs(where(float(v))-center)>MAX_TAG_RESIDUAL for v in interval):
            return fail('axis_position_conflict')
    # A dashed line must pass through the clean tag's centre. Contrast is
    # measured against its neighbouring rows rather than a hard-coded colour.
    def dashed(y):
        changes=[abs(image.getpixel((x,y))[1]-image.getpixel((x,y-2))[1])>32
                 and abs(image.getpixel((x,y))[1]-image.getpixel((x,y+2))[1])>32 for x in range(left,right-2)]
        transitions=sum(a!=b for a,b in zip(changes,changes[1:]))
        return len(changes)*.12<sum(changes)<len(changes)*.85 and transitions>len(changes)*.05
    line_rows = range(max(top+2,round(center)-2),min(bottom-1,round(center)+3))
    if interval is None:
        if not any(dashed(y) for y in line_rows):
            # A painted tag and an accurately aligned scale are prerequisites
            # for this alternative proof of the line; never reinterpret a near miss.
            edge_rows = [y for y in line_rows if last in candidates and abs(y-center) <= 0.5
                         and abs(where(last)-y) <= 1 and _band_edge_dashes(image, left, right-2, y)]
            if len(edge_rows) != 1:
                return fail('reference_line_missing')
            if audit is not None:
                audit['band_edge_line_row'] = edge_rows[0]
    else:
        rows = [y for y in line_rows if dashed(y)]
        if not rows:
            return fail('reference_line_missing')
        if rows != list(range(rows[0],rows[-1]+1)) or any(
                abs(where(float(v))-y)>MAX_TAG_RESIDUAL for v in interval for y in rows):
            return fail('axis_position_conflict')
        if audit is not None:
            audit['rounded_reference_proof'] = dict(source_rows=len(sidebar_levels),
                interval=[str(v) for v in interval], line_rows=rows)
    if audit is not None:audit['condition']='verified'
    return raw_last,where


def match_displayed_bins(image,box,bounds,marks,overview,model,anchor,step):
    """Return the sidebar only when it covers every native significant bin and maximum."""
    if not overview.get('raw_largest_value') or not overview.get('sidebar_levels'):
        return None
    if {'sidebar_levels','sidebar_shape','raw_largest_value'} & set(overview.get('ambiguous_fields',())):
        return None
    scale=axis_scale(image,box,bounds,marks)
    if scale is None:return None
    raw_last,where=scale
    try:
        height,runs=sample_groups(image,bounds,model,anchor,step,where,float(number(raw_last)[0]))
    except StageFailure:
        return None
    # A one-pixel uncertainty may not change the promoted rows. Interpolate
    # displayed coordinate resolution, never the amount or individual prices.
    signature=lambda groups:[(c,[round(v['price'],5) for v in rs]) for c,rs in groups]
    try:
        for dy in (-1,1):
            _,shifted=sample_groups(image,bounds,model,anchor,step,lambda p:where(p)+dy,float(number(raw_last)[0]))
            if signature(shifted)!=signature(runs):return None
    except StageFailure:
        return None
    rows=overview['sidebar_levels']
    native_max=number(overview['raw_largest_value'],True)[0]
    book={}
    for colour,members in runs:
        for row in members:
            matches=[r for r in rows if abs(float(number(r['raw_price'])[0])-row['price'])<=step*.35]
            if len(matches)!=1:return None
            source=matches[0]
            member={k:source[k] for k in ('raw_price','raw_value')}
            verified_member(row,member,step)
            price=number(member['raw_price'])[0]
            # The retained chart independently corroborates its tied maximum.
            # A weaker numerical sidebar row needs its own latest-column
            # reading before it can bypass Hover or Measure.
            if price in book or number(member['raw_value'],True)[0]!=native_max:return None
            book[price]=member
    leaders=[r for r in rows if number(r['raw_value'],True)[0]==native_max]
    if not leaders or any(number(r['raw_price'])[0] not in book for r in leaders):return None
    return raw_last,height,runs,book,book[number(leaders[0]['raw_price'])[0]]
