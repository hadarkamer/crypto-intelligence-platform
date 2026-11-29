"""Resolve a price-label conflict from visible movement at the already verified latest column."""
import asyncio
from contextlib import contextmanager, ExitStack, nullcontext
from datetime import datetime
from hashlib import sha256
from io import BytesIO
from math import ceil, floor
import re
import time

from PIL import Image, ImageChops
from playwright.sync_api import TimeoutError as BrowserTimeout

import modern_map_reader as ui
from model1_execution import StageFailure
from modern_map_axis import MAX_TAG_RESIDUAL
from modern_map_axis_ocr import TIMEOUT, _ocr_marks, axis_scale_live
from modern_map_cursor import _INSTALL, decode
from modern_map_evidence import PRICE, number, source_clock
from modern_map_surface import _INSPECT
from modern_map_tooltip import _DOM


_POINTER = """w => {
 let last=null;
 const move=e=>{if(e.isTrusted)last=[e.clientX,e.clientY]};
 document.addEventListener('pointermove',move,true);
 w.nativePoint=()=>last;
 w.releasePoint=()=>document.removeEventListener('pointermove',move,true);
}"""


class UnverifiedMotion(Exception):
    """Only a local inability to identify the moving label."""


def need(condition, reason):
    if not condition:
        raise UnverifiedMotion(reason)


def ambiguous_mark(receipt):
    if receipt.get('condition') not in ('reference_conflict', 'pointer_price_unverified'):
        return None
    candidates = {(m['text'], m['x'], m['y']) for m in receipt.get('pointer_evidence', ())
                  if m.get('reason') in ('at_reference_tag', 'ambiguous_pointer_off_axis')}
    return candidates.pop() if len(candidates) == 1 and len(receipt.get('tag_bands', ())) == 1 else None


def _unobstructed(page, box, rect):
    x,y,w,h = rect
    facts=page.evaluate('box => ('+_INSPECT+')(box).facts',list(box))
    need(all(c<=x or a>=x+w or d<=y or b>=y+h for a,b,c,d in facts['unknown']+facts['covered']),
         'motion_crop_obstructed')


@contextmanager
def _timed(stats, field):
    start=time.monotonic()
    try:
        yield
    finally:
        stats[field]=stats.get(field,0)+round((time.monotonic()-start)*1000)


def _covers_original_axis(original, first, second, axis):
    """Every source price-axis row must reappear *whole* at one genuine hover.

    A row shared by neither screenshot can represent a changed tick, digit or badge.
    Its former pixels cannot be used as a new cursor-off observation.
    """
    end,height=original.size
    if first.size!=original.size or second.size!=original.size or not 0<=axis<end:
        return False
    with original.crop((axis,0,end,height)) as saved, first.crop((axis,0,end,height)) as a, second.crop((axis,0,end,height)) as b:
        source=saved.tobytes()
        upper=a.tobytes()
        lower=b.tobytes()
    stride=(end-axis)*3
    return all(source[i:i+stride] in (upper[i:i+stride],lower[i:i+stride])
               for i in range(0,len(source),stride))


def _frame_marks(frame, dom, bounds, end):
    _,top,right,bottom = bounds
    labels = {(m[0],m[1],m[4],'canvas') for m in frame['marks']
              if len(m)>4 and isinstance(m[0],str) and len(m[0])<=40 and re.fullmatch(PRICE,m[0])}
    labels.update((text,x,y,'dom') for text,x,y in dom if re.fullmatch(PRICE,text) and len(text)<=40)
    return [dict(text=raw,x=x,y=y,source=source) for raw,x,y,source in sorted(labels)
            if right<x<end and top<=y<=bottom]


def _acquire(page, box, bounds, sample, guard, phase, emit, stack, frames, source, stats, can_reuse):
    bx,by,bw,bh = box
    left,top,right,bottom = bounds
    x,y = sample['latest_x'],sample['pointer_y']
    end = bx+bw
    need(x==right and bx<=left<right<end and by<=top<bottom<by+bh, 'motion_geometry_changed')
    clip_left = max(left, right-48)
    clip = (clip_left, top, end-clip_left, bottom-top+1)
    need(16<clip[2]<=450 and 32<clip[3]<=1400, 'motion_clip_outside_budget')
    rect=dict(zip(('x','y','width','height'),clip))
    target_time=datetime.fromisoformat(sample['latest_time'])
    off=(max(0,bx-2),max(0,by-2))
    y2=round(top+.72*(bottom-top))
    need(y2!=y, 'motion_positions_indistinct')
    original=stack.enter_context(source.crop((clip_left,top,end,bottom+1)))
    pointer_scope=getattr(page,'pointer_scope',nullcontext)
    with ExitStack() as control:
        stats['last_step']='pointer_lock'
        with _timed(stats,'pointer_wait_ms'):
            control.enter_context(pointer_scope())
        watch=page.evaluate_handle(ui.PAINT,[*box,True])
        def clean():
            try:watch.evaluate('w=>{w.releasePoint?.();w.restore()}')
            finally:
                try:watch.dispose()
                finally:page.mouse.move(*off)
        try:
            stats['last_step']='pointer_setup'
            watch.evaluate(_INSTALL,[box,bounds])
            watch.evaluate(_POINTER)
            page.mouse.move(*off)
            ui.wait_for(page,lambda:watch.evaluate('w=>w.cursorOff()'),timeout=3)
            for state,point in [('y1',(x,y)),('y2',(x,y2)),('off',off)]:
                stats['last_step']=state+'_move'
                guard()
                watch.evaluate('w=>w.cursorMove()')
                page.mouse.move(*point)
                def settled(include_dom=False):
                    # One browser turn binds the real pointer, source caption, and
                    # native label coordinates to the same paint and document.
                    view=watch.evaluate(
                        '(w,[p,box,dom])=>{if(w.nativePoint()?.join()!==p.join())return null;'
                        'const f=w.cursorRead();if(dom)f.dom=('+_DOM+')(box);return f;}',
                        [list(point),list(box),include_dom])
                    if not view:return None
                    if state=='off':return view if not view['tooltip'] else None
                    value=decode(view,x,sample['period_seconds'],True)
                    if not value:return None
                    stamp=source_clock(value[0],target_time,column=True,max_lag=sample['period_seconds'])
                    return view if stamp==target_time else None
                stats['last_step']=state+'_settle'
                try:
                    ui.wait_for(page,settled,timeout=3)
                except StageFailure as error:
                    if error.code=='source_not_readable' and error.reason is None:
                        raise UnverifiedMotion('motion_column_or_cursor_unverified_'+state) from error
                    raise
                reused=(state=='off' and can_reuse and _covers_original_axis(
                    original,frames['y1']['image'],frames['y2']['image'],right+1-clip_left))
                stats['last_step']=state+'_surface'
                _unobstructed(page,box,clip)
                if reused:
                    # This is the protected source phase's original capture. Never emit
                    # reconstructed pixels, or attribute it to a third browser screenshot.
                    with BytesIO() as data:
                        original.save(data,'PNG')
                        png=data.getvalue()
                else:
                    stats['last_step']=state+'_capture'
                    with _timed(stats,'screenshot_ms'):
                        png=ui.protected_clip(page,rect,guard)
                    stats['screenshots']+=1
                stats['last_step']=state+'_evidence'
                _unobstructed(page,box,clip)
                view=settled(True)
                need(view is not None, 'motion_column_or_cursor_changed')
                im=stack.enter_context(Image.open(BytesIO(png)))
                need(im.format=='PNG' and im.size==clip[2:] and len(png)<=192*1024, 'motion_crop_outside_budget')
                rgb=stack.enter_context(im.convert('RGB'))
                marks=_frame_marks(view,view['dom'],bounds,end)
                origin='existing_phase_capture' if reused else 'native_pointer_capture'
                frames[state]=dict(image=rgb,marks=marks,point=point)
                if state=='off':
                    stats['off_source']=origin
                emit('motion_frame',dict(phase=phase,state=state,column_time=sample['latest_time'],
                     pointer_css=list(point),clip_css=list(clip),png=png,marks=marks,origin=origin))
        except BaseException:
            try:clean()
            except Exception:pass
            raise
        else:clean()

    return clip


def _words(frame, local_axis, clip, cache, metrics):
    x,y,_,height=clip
    image=frame['image']
    with image.crop((local_axis,0,image.width,height)).convert('L') as strip:
        key=(strip.size,sha256(strip.tobytes()).digest())
        if key in cache:
            words,error=cache[key]
        else:
            words,error=_ocr_marks(strip,ui.limited_timeout(1000*TIMEOUT)/1000,metrics)
            cache[key]=(words,error)
    need(not error,'motion_axis_ocr_failed')
    return [w._replace(left=w.left+local_axis) for w in words]


def _palette(patch):
    colors=patch.getcolors(patch.width*patch.height)
    background=max(colors)[1]
    def contrast(color):
        return max(abs(a-b) for a,b in zip(color,background))
    span=max(contrast(color) for count,color in colors)
    ink={color for count,color in colors if count>=2 and contrast(color)>span/2}
    return background,ink


def _glyph_overlaps_band(word, restored, word_top, band):
    """An actual changed letter edge must enter the stationary band, even if its centre does not."""
    top=max(0,band[0]-word_top)
    bottom=min(word.height,band[1]+1-word_top)
    if top>=bottom:
        return False
    background,ink=_palette(word)
    current,previous=word.load(),restored.load()
    for y in range(top,bottom):
        for x in range(word.width):
            if current[x,y] not in ink:
                continue
            # An unchanged foreground pixel can acquire a new contrasting edge. The
            # foreground and neighbouring background must both be inside the overlap.
            for nx,ny in ((x-1,y),(x+1,y),(x,y-1),(x,y+1)):
                if 0<=nx<word.width and top<=ny<bottom and current[nx,ny]==background:
                    if current[x,y]!=previous[x,y] or background!=previous[nx,ny]:
                        return True
    return False


def _stationary_ink(original, hover, cuts, witness=None):
    """Prove the same fixed print underneath the tooltip shadow.

    The three thresholds come from the clean tag's own ink/background range, never
    from a currency or a permissible price difference.
    """
    with ImageChops.subtract(hover,original) as brightened:
        if brightened.getbbox():
            return False
    with original.convert('L') as left, hover.convert('L') as right:
        core_visible=False
        for index,cut in enumerate(cuts):
            lut=[255 if v>=cut else 0 for v in range(256)]
            with left.point(lut) as ma, right.point(lut) as mb:
                if ma.tobytes()!=mb.tobytes():
                    # A shadow may change antialiasing at a contour threshold.
                    # The darkest ink's silhouette must still match exactly.
                    if not core_visible or not _corner_shadow(original, hover):
                        return False
                    if witness is not None:
                        witness['stationary_tag_proof']='neutral_corner_shadow'
                    return True
                if index==0:
                    core_visible=ma.getextrema()==(0,255)
    return True


def _corner_shadow(clean, shaded):
    """Require one neutral shadow fading to an intact edge across the entire RGB patch.

    For each pixel derive the allowed interval of light transmission common to all its
    RGB channels (the same one-raster-unit compositing bound used for an adjacent tick).
    A shadow over the edge of the axis has to fade horizontally; a tooltip corner can
    also vary vertically. Propagate the lower bounds through both dimensions to prove
    that ONE monotone transmission field explains every stroke and its surroundings.
    """
    w,h=clean.size
    source,changed=clean.load(),shaded.load()
    for side in (0,w-1):
        if not all(source[side,y]==changed[side,y] for y in range(h)):
            continue
        cols=range(w) if side==w-1 else range(w-1,-1,-1)
        intervals=[]
        for y in range(h):
            row=[]
            for x in cols:
                lo,hi=0.,1.
                for old,new in zip(source[x,y],changed[x,y]):
                    if new>old:
                        return False
                    if old:
                        lo=max(lo,(new-1)/old)
                        hi=min(hi,(new+1)/old)
                if lo>hi:
                    return False
                row.append((lo,hi))
            intervals.append(row)
        for rows in (intervals,reversed(intervals)):
            previous=[0.]*w
            for row in rows:
                level=0.
                for i,(lo,hi) in enumerate(row):
                    level=max(level,previous[i],lo)
                    if level>hi:
                        break
                    previous[i]=level
                else:
                    continue
                break
            else:
                return True
    return False


def _same_tick_under_shadow(off, peer, rect):
    """Match a complete stationary tick independently of cursor OCR.

    A nearby tooltip can dim the left/right side of the axis. Anchor its neutral
    attenuation on unprinted background outside both glyph boxes. Across each
    column that same opacity has to explain every RGB component, including all
    tick strokes. Raster compositing permits a single 8-bit rounding unit.
    """
    left,top,right,bottom=rect
    def touching(f):
        return [w for w in f['words'] if w.left<right and left<w.left+w.width
                and w.top<bottom and top<w.top+w.height]
    a,b=touching(off),touching(peer)
    if len(a)!=1 or len(b)!=1 or a[0].text!=b[0].text:
        return False
    # Require the actual two OCR boxes to overlap, not just the cursor's large box.
    a,b=a[0],b[0]
    if max(a.left,b.left)>=min(a.left+a.width,b.left+b.width) or max(a.top,b.top)>=min(a.top+a.height,b.top+b.height):
        return False
    left=floor(min(left,a.left,b.left)); right=ceil(max(right,a.left+a.width,b.left+b.width))
    top=floor(min(top,a.top,b.top)); bottom=ceil(max(bottom,a.top+a.height,b.top+b.height))
    first,second=off['image'],peer['image']
    if not (0<=left<right<=first.width and 0<top<bottom<first.height):
        return False
    source,shaded=first.load(),second.load()
    references=[y for y in (top-1,bottom) if all(source[x,y]==source[left,y] for x in range(left,right))]
    if not references:
        return False
    intervals=[]
    intact=False
    for x in range(left,right):
        low,high=0,1
        equal=True
        for y in (*references,*range(top,bottom)):
            for old,new in zip(source[x,y],shaded[x,y]):
                if new>old:
                    return False
                if old:
                    low=max(low,(new-1)/old)
                    high=min(high,(new+1)/old)
                equal=equal and old==new
        if low<=0 or low>high:
            return False
        intact=intact or equal
        intervals.append((low,high))
    # The attenuation must fade continuously in one direction toward untouched
    # print. Independent per-pixel adjustments cannot explain a changed digit.
    def monotone(items):
        level=0
        for low,high in items:
            level=max(level,low)
            if level>high:
                return False
        return True
    return intact and (monotone(intervals) or monotone(reversed(intervals)))


def _moving_value(frames, state, peer, clip, band, tag_covered, peer_tag_cuts=()):
    x,y,_,_=clip
    f=frames[state]
    py=f['point'][1]-y
    candidates=[]
    for word in f['words']:
        if not word.top<=py<word.top+word.height:continue
        if any(w.text==word.text and w.top<=py<w.top+w.height
               for other in (peer,'off') for w in frames[other]['words']):continue
        if not any(m['text']==word.text and word.top<=m['y']-y<word.top+word.height
                   for m in f['marks']):continue
        rect=(floor(word.left),floor(word.top),ceil(word.left+word.width),ceil(word.top+word.height))
        with f['image'].crop(rect) as printed, frames['off']['image'].crop(rect) as outside, frames[peer]['image'].crop(rect) as other:
            # For a cursor covering the price tag the peer can carry a tooltip
            # shadow over the same underlying print. Recheck contours across the
            # *whole* candidate box; a change to any previously printed stroke fails.
            if outside.tobytes()!=other.tobytes() and not (
                    (tag_covered and peer_tag_cuts and _stationary_ink(outside,other,peer_tag_cuts)) or
                    _same_tick_under_shadow(frames['off'],frames[peer],rect)):
                continue
            if tag_covered and not _glyph_overlaps_band(printed,outside,rect[1],band):continue
            with ImageChops.difference(printed,outside) as diff:
                extent=diff.getbbox()
                if extent and extent[2]-extent[0]>=printed.width-2 and extent[3]-extent[1]>=printed.height-2:
                    candidates.append(word)
    need(len(candidates)==1,'moving_text_unverified_'+state)
    return candidates[0]


def _roles(frames, clip, right, tag_band, source, cache, metrics):
    x,y,w,h=clip
    axis=right+1-x
    lo,hi=(n-y for n in tag_band)
    need(0<axis<w and 0<lo<=hi<h-1,'motion_geometry_changed')
    off=frames['off']['image']
    # Bind reverse movement to the source raster whose scale/levels are being validated.
    with source.crop((right+1,y,x+w,y+h)) as original, off.crop((axis,0,w,h)) as restored:
        need(original.tobytes()==restored.tobytes(),'motion_axis_changed')
    for f in frames.values():
        f['words']=_words(f,axis,clip,cache,metrics)
    def tag(state):
        words=[word for word in frames[state]['words'] if lo<=word.mark[2]<=hi]
        need(len(words)==1,'motion_tag_not_unique')
        return words[0].text
    reference=tag('off')
    tag_rect=(axis,lo,w,hi+1)
    visible=[]
    shaded={}
    with off.crop(tag_rect) as printed, printed.convert('L') as grey:
        dark,light=grey.getextrema()
        cuts=tuple(dark+(light-dark)*fraction for fraction in (.25,.5,.75))
        for state in ('y1','y2'):
            with frames[state]['image'].crop(tag_rect) as other:
                identical=printed.tobytes()==other.tobytes()
                if identical or dark<light and _stationary_ink(printed,other,cuts,metrics):
                    need(tag(state)==reference,'motion_stationary_tag_disagrees')
                    visible.append(state)
                    if not identical:
                        shaded[state]=cuts
    need(visible,'motion_tag_not_visible_twice')
    metrics.setdefault('stationary_tag_proof','same_ink_contours' if shaded else 'identical_pixels')
    w1=_moving_value(frames,'y1','y2',clip,(lo,hi),'y1' not in visible,shaded.get('y2'))
    w2=_moving_value(frames,'y2','y1',clip,(lo,hi),'y2' not in visible,shaded.get('y1'))
    need(w1.top+w1.height<=w2.top or w2.top+w2.height<=w1.top,'motion_positions_overlap')
    if len(visible)==1:
        def palette(state,word):
            box=(floor(word.left), floor(word.top), ceil(word.left+word.width), ceil(word.top+word.height))
            with frames[state]['image'].crop(box) as patch:
                return _palette(patch)
        bg1,ink1=palette('y1',w1)
        bg2,ink2=palette('y2',w2)
        need(bg1==bg2 and ink1 & ink2,'motion_covering_label_style_disagrees')
    delta=frames['y2']['point'][1]-frames['y1']['point'][1]
    need(len({number(s)[0] for s in (reference,w1.text,w2.text)})==3 and
         (number(w2.text)[0]-number(w1.text)[0])*delta<0,'motion_price_direction_ambiguous')
    height=min(w1.height,w2.height)
    need(abs(w2.mark[2]-w1.mark[2]-delta)<=height/2 and
         min(abs(w1.left-w2.left),abs(w1.left+w1.width-w2.left-w2.width))<=height/2,
         'motion_displacement_ambiguous')
    return reference,w1,w2


def _corroborate_roles(reply,frames,clip,tag_band,explicit_price):
    """A proposed transcription may resolve a role only with an independent same-map price
    and native labels appearing at each cursor height and absent at that height elsewhere.
    The caller still checks the original mark, complete price scale and closing observation.
    """
    need(isinstance(reply,dict) and reply.get('status')=='assigned','vision_role_unverified')
    roles=reply.get('roles') or {}
    price=roles.get('fixed_tag')
    candidates=[price,roles.get('at_first'),roles.get('at_second')]
    need(all(isinstance(s,str) and len(s)<=32 and re.fullmatch(PRICE,s) for s in candidates),
         'vision_role_unverified')
    vals=[number(s)[0] for s in candidates]
    need(explicit_price is not None and vals[0]==number(explicit_price)[0] and len(set(vals))==3,
         'vision_reference_unconfirmed')
    top=clip[1]
    def at_band(state):
        return [w for w in frames[state]['words'] if tag_band[0]<=top+w.mark[2]<=tag_band[1]
                and number(w.text)[0]==vals[0]]
    need(len(at_band('off'))==1 and any(len(at_band(st))==1 for st in ('y1','y2')),
         'vision_reference_unconfirmed')
    words=[]
    for i,(state,peer) in enumerate((('y1','y2'),('y2','y1')),1):
        frame=frames[state]
        py=frame['point'][1]-top
        matches=[w for w in frame['words'] if w.top<=py<w.top+w.height and number(w.text)[0]==vals[i]
                 and any(m['text']==w.text and w.top<=m['y']-top<w.top+w.height for m in frame['marks'])]
        need(len(matches)==1,'vision_cursor_unconfirmed')
        word=matches[0]
        need(not any(w.text==word.text and w.top<=py<w.top+w.height for st in (peer,'off')
                     for w in frames[st]['words']), 'vision_cursor_unconfirmed')
        words.append(word)
    a,b=words
    delta=frames['y2']['point'][1]-frames['y1']['point'][1]
    need(delta != 0 and (vals[2]<vals[1])==(delta>0) and abs(b.mark[2]-a.mark[2]-delta)<=min(a.height,b.height)/2
         and (a.top+a.height<=b.top or b.top+b.height<=a.top),'vision_cursor_unconfirmed')
    return price,a,b


def resolve(page,frame,box,bounds,labels,reference,sample,cache,receipt,mark,phase,guard,emit,*,verify_epoch=None,verify_vision_column=None):
    """Keep all original axis checks, removing only the mark demonstrably moving with the pointer."""
    started=time.monotonic()
    audit=dict(name='basic_'+phase+'_axis_motion',status='failed',initial_condition=receipt['condition'],
               condition='motion_unverified',column_time=sample['latest_time'],captures=0,ocr_calls=0,
               pointer_wait_ms=0,acquire_ms=0,decode_ms=0,screenshot_ms=0,screenshots=0)
    frames={}
    try:
        with ExitStack() as stack:
            local_deadline=stack.enter_context(ExitStack())
            local_deadline.enter_context(ui.map_access_budget(ui.limited_timeout(1000*TIMEOUT)/1000))
            guard()
            # Two new price strips require two decodes. Reserve their observed cost
            # (at least one second for each invocation on the one-core service) within
            # the original ten-second cap, including time spent waiting on the pointer.
            per_call=receipt.get('ocr_elapsed_ms',0)/max(1,receipt.get('ocr_calls',0))
            reserve=round(2*max(1000,per_call))
            remaining=ui.limited_timeout(1000*TIMEOUT)
            audit['decode_reserve_ms']=reserve
            need(remaining>reserve,'motion_decode_budget_unavailable')
            with _timed(audit,'acquire_ms'), ui.map_access_budget((remaining-reserve)/1000):
                clip=_acquire(page,box,bounds,sample,guard,phase,emit,stack,frames,frame,audit,verify_epoch is not None)
                guard()
                if audit.get('off_source')=='existing_phase_capture':
                    audit['last_step']='recheck_source_epoch'
                    verify_epoch()
                ui.limited_timeout(1)
            audit['last_step']='decode'
            with _timed(audit,'decode_ms'):
                try:
                    price,w1,w2=_roles(frames,clip,bounds[2],receipt['tag_bands'][0],frame,cache,audit)
                except UnverifiedMotion as first:
                    advisor=getattr(page,'__dict__',{}).get('price_role_advisor')
                    if not advisor or not verify_epoch or not verify_vision_column or str(first) not in (
                            'motion_tag_not_unique','motion_tag_not_visible_twice',
                            'moving_text_unverified_y1','moving_text_unverified_y2'):
                        raise
                    from modern_map_vision import frame_payload
                    evidence=frame_payload(frames,phase,sample['latest_time'])
                    if not evidence:
                        raise
                    verify_epoch()
                    # Provider wait runs outside the local decode allowance; the job's
                    # outer deadline still applies. The pointer scope ended in _acquire.
                    remaining_local=ui.limited_timeout(1000*TIMEOUT)
                    local_deadline.close()
                    with _timed(audit,'vision_elapsed_ms'):
                        reply=advisor(evidence)
                    local_deadline.enter_context(ui.map_access_budget(ui.limited_timeout(remaining_local)/1000))
                    audit['vision_status']=reply.get('status','incomplete_reply')
                    if audit['vision_status']!='assigned':
                        raise first
                    verify_epoch()
                    try:
                        price,w1,w2=_corroborate_roles(reply,frames,clip,receipt['tag_bands'][0],reference)
                    except UnverifiedMotion as validation:
                        audit['vision_status']=str(validation)
                        raise first
                    verify_vision_column()
                    audit['stationary_tag_proof']='direct_source_and_cursor_movement'
                audit.update(reference=price,cursor_values=[w1.text,w2.text])
                need(number(mark[0])[0]==number(w1.text)[0], 'motion_original_mark_disagrees')
                # Prove that the actual sampled text belongs to this axis label, not another
                # number with the same value in another chart control.
                need(any(m['text']==mark[0] and abs(m['x']-mark[1])<=1 and abs(m['y']-mark[2])<=1
                         for m in frames['y1']['marks']), 'motion_original_mark_disagrees')
                need(reference is None or number(reference)[0]==number(price)[0], 'motion_explicit_price_disagrees')
                kept=[m for m in labels if tuple(m[:3])!=mark]
                need(len(kept)<len(labels),'motion_original_mark_disagrees')
                verification={}
                result=axis_scale_live(frame,box,bounds,kept,reference=reference,cache=cache,
                                       pointer_y=sample['pointer_y'],observe=verification.update,
                                       timeout=ui.limited_timeout(1000*TIMEOUT)/1000)
                audit['ocr_calls']+=verification.get('ocr_calls',0)
                need(result is not None and number(result[0])[0]==number(price)[0],
                     verification.get('condition','motion_axis_unverified'))
                for s,word in [('y1',w1),('y2',w2)]:
                    need(abs(result[1](float(number(word.text)[0]))-frames[s]['point'][1])<=MAX_TAG_RESIDUAL,
                         'motion_cursor_scale_disagrees')
            ui.limited_timeout(1)
            audit.update(status='ok',condition='verified',last_step='complete')
            # The phase readout accounts for its original OCR. Additional calls belong
            # to the motion stage alone. Keep the original pointer conflict in its evidence.
            receipt.update((name,value) for name,value in verification.items()
                           if name not in ('ocr_calls','ocr_elapsed_ms','elapsed_ms','pointer_evidence'))
            receipt['method']='tesseract'
            return result
    except UnverifiedMotion as exc:
        audit['condition']=str(exc)
        return None
    except asyncio.CancelledError:
        audit['condition']='motion_cancelled'
        raise
    except (TimeoutError,BrowserTimeout):
        audit['condition']='native_capture_timed_out'
        raise
    except StageFailure as exc:
        audit['condition']=getattr(exc,'basic_reason',None) or exc.reason or exc.code
        raise
    finally:
        # Report exclusive pointer-wait, acquisition, and local decoding durations.
        audit['acquire_ms']=max(0,audit['acquire_ms']-audit['pointer_wait_ms'])
        audit.update(captures=len(frames),elapsed_ms=round(1000*(time.monotonic()-started)))
        emit('stage',audit)
