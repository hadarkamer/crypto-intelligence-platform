"""Check an uncalibrated rail using source pixels rather than model coordinates as scale points."""
from hashlib import sha256
from statistics import median

from modern_map_axis import axis_scale
from modern_map_axis_ocr import (TIMEOUT, _covered_punctuation, _covered_tick_glyph, _cut_tick,
                                 _ocr_marks, _touches_tag_fragment)


def _same_mark(mark, word, clip):
    x, y, width, height = clip
    px, py = x + mark['x']*(width-1)/1000, y + mark['y']*(height-1)/1000
    # Positions only nominate a native word. Native rectangle centres, never
    # model-supplied coordinates, determine the slope, coverage and residual.
    return (word.left-2 <= px <= word.left+word.width+2 and
            word.top-2 <= py <= word.top+word.height+2)


def _native_words(frame, box, bounds, timeout, cache, audit):
    _,top,right,bottom = bounds
    end = min(frame.width, box[0]+box[2])
    if not (14 <= end-right <= 150 and 0 < bottom-top <= 4096 and timeout > 0):
        return [], 'visual_axis_geometry_or_deadline'
    strip = frame.crop((right+1,top,end,bottom+1)).convert('L')
    key = strip.size, sha256(strip.tobytes()).digest()
    if cache is not None and key in cache:
        words,error = cache[key]
        audit['ocr_cache_hit'] = True
    else:
        words,error = _ocr_marks(strip,min(TIMEOUT,timeout),audit)
        if cache is not None:
            cache[key] = words,error
    return [w._replace(left=w.left+right+1,top=w.top+top) for w in words], error


def native_rail(frame,box,bounds,receipt,roles,*,clip,timeout,cache,audit):
    from modern_map_visual_proof import _geometries, _price, _ticks

    def reject(reason):
        audit['condition'] = reason
        return None

    if not isinstance(roles, dict) or roles.get('status') != 'assigned':
        return reject('visual_axis_no_assignment')
    marks = roles.get('marks')
    if not isinstance(marks,list) or not 5 <= len(marks) <= 8 or not clip or len(clip)!=4:
        return reject('visual_axis_incomplete_marks')
    x,y,w,h = clip
    left,top,right,bottom = bounds
    end = min(frame.width,box[0]+box[2])
    if (list(bounds) != receipt.get('plot_rect') or not 0<=left<right<end<=frame.width
            or not 0<=top<bottom<frame.height or frame.mode!='RGB' or w<1 or h<1
            or not (0 <= x < right and x+w >= end and 0<= y <= top and y+h > bottom)):
        return reject('visual_axis_crop_context')
    for mark in marks:
        if (not isinstance(mark, dict) or mark.get('frame')!='off'
                or mark.get('kind') not in ('reference_tag','covered_tick','axis_tick')
                or any(type(mark.get(k)) is not int or not 0<=mark[k]<=1000 for k in ('x','y'))
                or (mark.get('text') is not None or mark['kind']!='covered_tick') and not _price(mark.get('text'))):
            return reject('visual_axis_invalid_mark')
    tags=[m for m in marks if m['kind']=='reference_tag']
    anchors=[m for m in marks if m['kind']=='axis_tick']
    covers=[m for m in marks if m['kind']=='covered_tick']
    if len(tags)!=1 or not 4<=len(anchors)<=6 or len(covers)>1:
        return reject('visual_axis_incomplete_marks')
    source = dict(receipt)
    # Re-identify native badges even when the ordinary decode exited before
    # filling its audit. This does not depend on a successfully calibrated axis.
    initial = {}
    axis_scale(frame,box,bounds,[],audit=initial)
    source['tag_bands'] = initial.get('tag_bands', [])
    tag = tags[0]
    px,py=x+tag['x']*(w-1)/1000,y+tag['y']*(h-1)/1000
    nominated=[g for g in _geometries(frame,box,bounds,source) if g[0]<=py<=g[1] and g[2][0]<=px<g[2][2]]
    if len(nominated)!=1:
        return reject('visual_axis_tag_location_unconfirmed')
    geometry=nominated[0]; band=geometry[:2]
    words,error=_native_words(frame,box,bounds,timeout,cache,audit)
    if error or not words:
        return reject(error or 'visual_axis_no_native_words')
    intact=[a for a in words if a.top+a.height < band[0]-1 or a.top > band[1]+2]
    regular_height=median(a.height for a in intact) if len(intact)>=4 else None
    certified=[]
    for anchor in anchors:
        matched=[word for word in intact if _same_mark(anchor,word,clip)]
        if len(matched)!=1 or matched[0].text!=anchor['text'] or matched[0] in certified:
            return reject('visual_axis_tick_transcription_or_location')
        certified.append(matched[0])
    # A model must point out the physical source conflict to suppress it. A
    # plausible price after dropping an inconvenient tick is never evidence.
    def physically_hidden(word):
        return (_covered_tick_glyph(word,band,frame,words) or _covered_punctuation(word,band,frame,words)
                or _cut_tick(word,band,frame,regular_height) or _touches_tag_fragment(word,band,regular_height,frame))

    previous={(p['text'],p['x'],p['y']) for p in receipt.get('occluded_ticks',[])}
    excluded=[word for word in words if word.mark in previous and word not in certified and physically_hidden(word)]
    for cover in covers:
        matches=[word for word in words if _same_mark(cover,word,clip)]
        if len(matches)!=1 or matches[0] in certified:
            return reject('visual_axis_covered_mark_location')
        word=matches[0]
        if not physically_hidden(word):
            return reject('visual_axis_occlusion_not_visible')
        if word not in excluded:
            excluded.append(word)

    def point(word):
        raw,wx,wy=word.mark
        return {'text':raw,'x':wx,'y':wy}

    source['ocr_marks']=[point(word) for word in words]
    source['occluded_ticks']=[point(word) for word in excluded]
    source['ticks']=[point(word) for word in certified]
    if not _ticks(source,geometry,bounds):
        return reject('visual_axis_nominated_span_or_scale')
    # Require independently consistent unnamed marks too, including the site's
    # native canvas/DOM readings unless the original pointer-off proof cleared them.
    source['ticks']=[point(word) for word in words if word not in excluded]
    cleared={(m['text'],m['x'],m['y']) for m in receipt.get('pointer_evidence',[]) if m.get('reason') in (
        'absent_on_pointer_off_axis','different_label_on_pointer_off_axis','blank_pointer_row_adjacent_to_tick',
        'blank_pointer_row_adjacent_to_tag','fixed_label_on_pointer_off_axis')}
    for m in receipt.get('direct_marks',[]):
        if (m['text'],m['x'],m['y']) not in cleared:
            source['ticks'].append(m)
    if not _ticks(source,geometry,bounds):
        return reject('visual_axis_other_source_marks_conflict')
    audit.update(native_tick_anchors=len(certified),native_covered_ticks=[a.text for a in excluded])
    return source,tag
