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
from modern_map_cells import _agree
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


def _fixed_print(frames, clip, right, band):
    """A real badge has a complete, unchanged printed interior in off and one hover."""
    from modern_map_axis_ocr import _tag_ink
    x,y,w,_=clip
    lo,hi=(n-y for n in band)
    off=frames['off']
    printed=[word.text for word in off.get('words',()) if lo<=word.mark[2]<=hi]
    need(len(printed)==1,'motion_fixed_print_unverified')
    detected=_tag_ink(off['image'],right-x,w,(lo,hi))
    need(detected is not None,'motion_fixed_print_unverified')
    rect,grey,ink,rectangular=detected
    with grey:
        need(rectangular and ink[0]>0 and ink[1]>0 and ink[2]<grey.width and ink[3]<grey.height,
             'motion_fixed_print_clipped')
        dark,light=grey.getextrema()
    need(dark<light,'motion_fixed_print_unverified')
    cuts=tuple(dark+(light-dark)*k for k in (.25,.5,.75))
    with off['image'].crop(rect) as original:
        for state in ('y1','y2'):
            frame=frames[state]
            if [word.text for word in frame.get('words',()) if lo<=word.mark[2]<=hi]!=printed:
                continue
            with frame['image'].crop(rect) as peer:
                if (peer.tobytes()==original.tobytes() or
                        _corner_shadow(original,peer) and _stationary_ink(original,peer,cuts)):
                    return printed[0]
    raise UnverifiedMotion('motion_fixed_print_changed')


def _painted_cursor(frames, state, peer, clip, right, proposed):
    """Bind the transcript to a native draw at this pointer and a label that moves away."""
    x,y,_,_=clip
    frame=frames[state]
    px,py=frame['point']
    native={(m['text'],m['x'],m['y']) for m in frame['marks']
            if abs(m['y']-py)<=.5 and m['x']>px}
    need(px==right and len(native)==1,'motion_native_cursor_ambiguous')
    text,left,_=native.pop()
    need(re.fullmatch(PRICE,text),'motion_cursor_not_numeric')
    words=[v for v in frame['words'] if v.top<=py-y<v.top+v.height
           and v.left-1<=left-x<=v.left+v.width]
    need(len(words)==1,'motion_cursor_glyph_missing')
    word=words[0]
    # A second reading can resolve an OCR disagreement only when it independently
    # matches the exact text CoinGlass painted for this particular pointer event.
    reading=proposed if proposed is not None else word.text
    need(isinstance(reading,str) and len(reading)<=40 and re.fullmatch(PRICE,reading)
         and number(reading)==number(text),'motion_cursor_transcription_disagrees')
    rect=(floor(word.left),floor(word.top),ceil(word.left+word.width),ceil(word.top+word.height))
    with frame['image'].crop(rect) as current:
        bg,ink=_palette(current)
        need(ink,'motion_cursor_glyph_missing')
        for other_state in (peer,'off'):
            other=frames[other_state]
            need(not any(m['text']==text and abs(m['x']-left)<=.5 and abs(m['y']-py)<=.5 for m in other['marks'])
                 and not any(w.text==text and w.top<=py-y<w.top+w.height for w in other['words']),
                 'motion_cursor_did_not_move')
            with other['image'].crop(rect) as earlier,ImageChops.difference(current,earlier) as delta:
                # The whole printed span must change with the pointer. A new
                # tooltip elsewhere or a recoloured edge beside a tick cannot qualify.
                ext=delta.getbbox()
                need(ext and ext[2]-ext[0]>=current.width-2 and ext[3]-ext[1]>=current.height-2,
                     'motion_cursor_did_not_move')
    return word._replace(text=text),bg,ink


def _nominated_motion_axis(frames,frame,box,bounds,clip,receipt,mark,labels,sample,cache,reference,sidebar_levels,roles=None):
    if not all(f.get('words') for f in frames.values()) or not _axis_unchanged(frames,frame,clip,bounds):
        return None
    try:
        fixed=_fixed_print(frames,clip,bounds[2],receipt['tag_bands'][0])
        if roles is not None:
            y=roles.get('tag_y')
            lo,hi=receipt['tag_bands'][0]
            need(roles.get('witness')=='fixed_tag_and_moving_cursor' and type(y) is int and 0<=y<=1000
                 and lo<=clip[1]+(clip[3]-1)*y/1000<=hi
                 and all(isinstance(roles.get(k),str) and len(roles[k])<=40 and re.fullmatch(PRICE,roles[k])
                         for k in ('fixed_tag','at_first','at_second'))
                 and number(roles['fixed_tag'])==number(fixed),
                 'vision_reference_unconfirmed')
        first,bg1,ink1=_painted_cursor(frames,'y1','y2',clip,bounds[2],roles.get('at_first') if roles else None)
        second,bg2,ink2=_painted_cursor(frames,'y2','y1',clip,bounds[2],roles.get('at_second') if roles else None)
        need(bg1==bg2 and ink1 & ink2 and
             (first.top+first.height<=second.top or second.top+second.height<=first.top),'motion_label_style_or_position_changed')
        need(len({number(w)[0] for w in (first.text,second.text,fixed)})==3,'motion_price_direction_ambiguous')
        _confirm_original_marker(frames,mark,first)
        kept=[m for m in labels if tuple(m[:3])!=mark]
        need(len(kept)+1==len(labels),'motion_original_mark_disagrees')
        verified={}
        result=axis_scale_live(frame,box,bounds,kept,reference=reference,cache=cache,pointer_y=sample['pointer_y'],
                               observe=verified.update,sidebar_levels=sidebar_levels,
                               timeout=ui.limited_timeout(1000*TIMEOUT)/1000)
        need(result and number(result[0])==number(fixed),'motion_native_line_unverified')
        _confirm_cursor_scale(frames,first,second,result)
        return result,verified
    except UnverifiedMotion:
        return None


def _corroborate_roles(reply,frames,clip,tag_band,explicit_price):
    """A proposed transcription may resolve a role only with an independent same-map price
    and native labels appearing at each cursor height and absent at that height elsewhere.
    The caller still checks the original mark, complete price scale and closing observation.
    """
    need(isinstance(reply,dict) and reply.get('status')=='assigned','vision_role_unverified')
    roles=reply.get('roles') or {}
    need(isinstance(roles,dict),'vision_incomplete_reply')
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


def _dispatch_question(phase, audit, advisor, frames, question, sample, guard_epoch, check_column, spend,
                       *,remaining_job=None,local_seconds=0,source_time=None,actions=(),issue=None,bands=None):
    """The sole one-per-job allowance covers both phases and a source restart."""
    from modern_map_vision import frame_payload
    if not advisor:
        raise UnverifiedMotion('vision_service_unavailable')
    need('vision_dispatched' not in spend, 'vision_job_already_reserved')
    options=dict(source_time=source_time,actions=actions,issue=issue) if issue else {}
    evidence=frame_payload(frames,phase,sample.get('latest_time'),question=question,bands=bands,**options)
    need(evidence,'vision_invalid_evidence')
    started_check=time.monotonic()
    guard_epoch()
    if check_column:check_column()
    # Opening also owes a separate closing observation. Leave room for the
    # callback, the measured source rechecks and the remaining local decode
    # allocation, using the actual deadline of the native job.
    if remaining_job:
        from modern_map_vision import callback_timeout
        checks=(time.monotonic()-started_check)*(2 if phase=='opening' else 1)
        need(remaining_job()>callback_timeout(question)+checks+local_seconds,'vision_job_time_insufficient')
    # HMAC and durable server reservation bind the request to the current lane's
    # job. Mark before IPC even if the send or acknowledgement is lost.
    spend.add('vision_dispatched')
    audit.update(vision_question=question,last_step='vision')
    with _timed(audit,'vision_elapsed_ms'):
        reply=advisor(evidence)
    status=reply.get('status') if isinstance(reply,dict) else None
    if not isinstance(status,str) or not re.fullmatch(r'[a-z][a-z0-9_]{0,40}',status):
        status='incomplete_reply'
    audit['vision_status']=status
    delivery=reply.get('delivery_state') if isinstance(reply,dict) else None
    if delivery in ('not_dispatched_by_this_request','dispatch_started_unconfirmed','provider_responded','delivery_unconfirmed'):
        audit['vision_delivery_state']=delivery
    if isinstance(reply,dict) and isinstance(reply.get('binding'),str) and re.fullmatch('[a-f0-9]{64}',reply['binding']):
        audit['vision_binding']=reply['binding']
    # A returned price or requested follow-up cannot reopen a stale observation.
    guard_epoch()
    if check_column:check_column()
    need(status in ('assigned','needs_observation'), 'vision_'+status)
    return reply


def question_for(receipt):
    return 'trace_line' if receipt.get('reference') or len(receipt.get('reference_candidates',[]))==1 else 'read_tag'


def _role_bands(frames, clip, tag_band):
    """Three disjoint regions expressed in original crop pixels, ordered top to bottom.

    The returned letter has no semantic role. Attributions still require matching
    prices, the stationary tag, two native cursor witnesses and the verified scale.
    """
    top,height=clip[1],clip[3]
    centers=sorted([(tag_band[0]+tag_band[1])//2-top,
                    *(frames[name]['point'][1]-top for name in ('y1','y2'))])
    if centers[0]<7 or centers[-1]>=height-7 or min(b-a for a,b in zip(centers,centers[1:]))<6:
        return None
    spans=[]
    for i,center in enumerate(centers):
        gaps=[abs(center-peer) for j,peer in enumerate(centers) if i!=j]
        half=min(7,(min(gaps)-1)//2)
        spans.append([center-half,center+half])
    return spans


def _visual_crop(frame,chart,bounds,surface,max_width=450):
    """Copy only plot + right-axis pixels from this protected, cursor-off phase."""
    left,top,right,bottom=bounds
    end=min(chart[0]+chart[2],frame.width)
    x=max(left,end-max_width)
    need(0<=x<right<end and 32<bottom-top+1<=1400 and 0<=top<=bottom<frame.height,
         'visual_source_crop_unusable')
    need(surface is not None and all(c<=x or a>=end or d<=top or b>bottom
         for a,b,c,d in surface['unknown']+surface['covered']), 'visual_source_crop_obstructed')
    return x,top,end-x,bottom-top+1


def _explicit_column_value(page,box,bounds,sample,guard,stats):
    """Read only an explicitly named price inside the dated latest-column tooltip."""
    x,y=sample['latest_x'],sample['pointer_y']
    off=(max(0,box[0]-2),max(0,box[1]-2))
    target=datetime.fromisoformat(sample['latest_time'])
    # Restrict to dt/dd or table label/value pairs inside the *same* tooltip
    # that printed both its verified timestamp and latest-column caption.
    selector=r"""(w, [point,bounds])=>{
      const f=w.cursorRead();
      if(w.nativePoint()?.join()!==point.join()||f.tooltip.length!==1)return null;
      const [stamp,caption]=f.tooltip[0], [l,t,r,b]=bounds, values=new Set();
      const norm=s=>(s||'').replace(/\s+/g,' ').trim();
      for(const label of document.querySelectorAll('dt,th,td')){
        if(!/^(?:reference \(last price\)|reference price|last price)$/i.test(norm(label.innerText)))continue;
        const value=label.nextElementSibling;
        if(!value||!['DD','TD'].includes(value.tagName)||!value.checkVisibility({checkOpacity:true,checkVisibilityCSS:true}))continue;
        const text=norm(value.innerText);
        if(!/^(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?$/.test(text)||text.length>40)continue;
        for(let el=label.parentElement;el&&el!==document.body;el=el.parentElement){
          const z=el.getBoundingClientRect();
          if(z.width>(r-l)*.9||z.height>(b-t)*.95)break;
          if(z.width>0&&z.height>0&&z.left>=l&&z.right<=r+1&&z.top>=t&&z.bottom<=b+1&&
              el.contains(value)&&norm(el.innerText).includes(stamp)&&norm(el.innerText).includes(caption)){
            values.add(text);break;
          }
        }
      }
      return {frame:f,values:[...values]};
    }"""
    with ExitStack() as cleanup:
        with _timed(stats,'pointer_wait_ms'):
            cleanup.enter_context(getattr(page,'pointer_scope',nullcontext)())
        guard()
        watch=page.evaluate_handle(ui.PAINT,[*box,True])
        def restore():
            try:watch.evaluate('w=>{w.releasePoint?.();w.restore()}')
            finally:
                try:watch.dispose()
                finally:page.mouse.move(*off)
        cleanup.callback(restore)
        watch.evaluate(_INSTALL,[box,bounds])
        watch.evaluate(_POINTER)
        page.mouse.move(*off)
        ui.wait_for(page,lambda:watch.evaluate('w=>w.cursorOff()'),timeout=2)
        watch.evaluate('w=>w.cursorMove()')
        page.mouse.move(x,y)
        def at_column():
            observed=watch.evaluate(selector,[[x,y],list(bounds)])
            if not observed:return None
            decoded=decode(observed['frame'],x,sample['period_seconds'],True)
            if not decoded:return None
            try:
                stamp=source_clock(decoded[0],target,column=True,max_lag=sample['period_seconds'])
            except StageFailure as error:
                raise UnverifiedMotion('visual_column_value_unconfirmed') from error
            need(stamp==target,'visual_column_changed')
            return observed
        matched=ui.wait_for(page,at_column,timeout=2)
        guard()
        return matched['values'][0] if len(matched['values'])==1 else None


def _axis_unchanged(frames,frame,clip,bounds):
    x,y,w,h=clip
    with frame.crop((bounds[2]+1,y,x+w,y+h)) as original, frames['off']['image'].crop((bounds[2]+1-x,0,w,h)) as outside:
        return original.tobytes()==outside.tobytes()


def _confirm_original_marker(frames,mark,word):
    need(number(mark[0])[0]==number(word.text)[0] and
         any(m['text']==mark[0] and abs(m['x']-mark[1])<=1 and abs(m['y']-mark[2])<=1
             for m in frames['y1']['marks']), 'motion_original_mark_disagrees')


def _confirm_cursor_scale(frames,w1,w2,result):
    for state,word in (('y1',w1),('y2',w2)):
        need(abs(result[1](float(number(word.text)[0]))-frames[state]['point'][1])<=MAX_TAG_RESIDUAL,
             'motion_cursor_scale_disagrees')


def resolve(page,frame,box,bounds,labels,reference,sample,cache,receipt,mark,phase,guard,emit,*,verify_epoch=None,
            verify_vision_column=None,sidebar_levels=None,source_surface=None,vision_spend=None,templates=None,epoch_key=None,model=None,price_step=None,prechecked=False,defer_static=False):
    """Keep the clear path unchanged. Additional source work is bounded per ambiguous phase."""
    from modern_map_visual_proof import adjudicate,eligible,glyph_template,local_proof,recheck_template
    started=time.monotonic()
    audit=dict(name='basic_'+phase+'_axis_motion',status='failed',initial_condition=receipt['condition'],
               condition='motion_unverified',column_time=sample['latest_time'],captures=0,ocr_calls=0,
               pointer_wait_ms=0,acquire_ms=0,decode_ms=0,screenshot_ms=0,screenshots=0)
    frames={}
    optics={}
    assisted=verify_epoch is not None and verify_vision_column is not None and vision_spend is not None
    advisor=getattr(page,'__dict__',{}).get('price_role_advisor')
    proof_options=dict(reference=reference,sidebar_levels=sidebar_levels,model=model,price_step=price_step)
    def local_geometry():
        result=local_proof(frame,box,bounds,receipt,audit=optics,**proof_options)
        if not result and phase=='closing' and templates is not None and epoch_key in templates:
            result=recheck_template(frame,box,bounds,receipt,templates[epoch_key],audit=optics,**proof_options)
            if result:audit['stationary_tag_proof']='fresh_phase_glyph_and_line'
        return result
    def publish(result,method):
        verified_price=result[0]
        need(reference is None or _agree(number(reference),number(verified_price)),'visual_explicit_price_disagrees')
        guard()
        ui.limited_timeout(1)
        audit.update(status='ok',condition='verified',reference=verified_price,last_step='complete',stationary_tag_proof=method)
        if phase=='opening' and method=='source_corroborated_vision' and templates is not None and epoch_key is not None:
            template=glyph_template(frame,box,bounds,receipt,optics.get('printed_reference',roles.get('fixed_tag',verified_price)),
                                    tag_band=optics.get('tag_band'))
            if template:templates[epoch_key]=template
        receipt.update(condition='verified',reference=verified_price)
        return result
    try:
        with ExitStack() as stack:
            local_deadline=stack.enter_context(ExitStack())
            local_deadline.enter_context(ui.map_access_budget(ui.limited_timeout(1000*TIMEOUT)/1000))
            guard()
            if mark is None:
                # A complete source crop and calibrated axis are mandatory even for an
                # unfamiliar problem. Eligibility is physical, not a list of error names.
                need(assisted and (prechecked or eligible(frame,box,bounds,receipt)),receipt['condition'])
                with _timed(audit,'decode_ms'):
                    result=local_geometry()
                if result:
                    return publish(result,audit.get('stationary_tag_proof','source_line_geometry'))
                need(not optics.get('precision_unavailable'),'visual_source_precision_unavailable')
                need(not optics.get('visual_evidence_unavailable'),optics.get('condition','visual_source_unconfirmed'))
                question=question_for(receipt)
            else:
                # Leave room for the two new price strips on this same one-core
                # worker. Acquisition and its cursor lock never extend into IPC.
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
                        # Cursor attribution requires three real observations, an unchanged
                        # phase axis and two independent numeric source events.
                        if not (assisted and set(frames)=={'y1','y2','off'}
                                and all(f.get('image') is not None for f in frames.values())
                                and _axis_unchanged(frames,frame,clip,bounds)):
                            raise
                        audit['motion_condition']=str(first)
                        native=_nominated_motion_axis(frames,frame,box,bounds,clip,receipt,mark,labels,sample,
                                                      cache,reference,sidebar_levels)
                        if native:
                            result,verified=native
                            audit['ocr_calls']+=verified.get('ocr_calls',0)
                            receipt.update(ticks=verified.get('ticks',[]))
                            return publish(result,'fixed_badge_and_native_cursor')
                        question='identify_roles'
                    else:
                        audit.update(reference=price,cursor_values=[w1.text,w2.text])
                        _confirm_original_marker(frames,mark,w1)
                        need(reference is None or _agree(number(reference),number(price)), 'motion_explicit_price_disagrees')
                        kept=[m for m in labels if tuple(m[:3])!=mark]
                        need(len(kept)<len(labels),'motion_original_mark_disagrees')
                        verification={}
                        result=axis_scale_live(frame,box,bounds,kept,reference=reference,cache=cache,
                            pointer_y=sample['pointer_y'],observe=verification.update,sidebar_levels=sidebar_levels,
                            timeout=ui.limited_timeout(1000*TIMEOUT)/1000)
                        audit['ocr_calls']+=verification.get('ocr_calls',0)
                        if not result and assisted and eligible(frame,box,bounds,verification):
                            receipt.update(verification)
                            result=local_geometry()
                        if result:
                            need(_agree(number(result[0]),number(price)),'motion_stationary_tag_disagrees')
                            _confirm_cursor_scale(frames,w1,w2,result)
                            ui.limited_timeout(1)
                            receipt.update((k,v) for k,v in verification.items()
                                if k not in ('ocr_calls','ocr_elapsed_ms','elapsed_ms','pointer_evidence'))
                            receipt['method']='tesseract'
                            return publish(result,audit.get('stationary_tag_proof','identical_pixels'))
                        need(assisted and eligible(frame,box,bounds,verification),
                             verification.get('condition','motion_axis_unverified'))
                        need(not optics.get('precision_unavailable'),'visual_source_precision_unavailable')
                        # Label roles were solved, but the line/scale check remained open.
                        question='trace_line'
            need(assisted,'visual_source_unconfirmed')
            if defer_static and question!='identify_roles':
                # The caller sends a pre-calibration question with both line and
                # complete rail evidence. Never spend the job slot twice.
                raise UnverifiedMotion(optics.get('condition') or receipt['condition'])
            if question!='identify_roles':
                clip=_visual_crop(frame,box,bounds,source_surface)
                crop=stack.enter_context(frame.crop((clip[0],clip[1],clip[0]+clip[2],clip[1]+clip[3])))
                evidence={'off':{'image':crop}}
            else:
                evidence=frames
            _unobstructed(page,box,clip)
            local_remaining=ui.limited_timeout(1000*TIMEOUT)
            local_deadline.close()
            bands=_role_bands(frames,clip,receipt['tag_bands'][0]) if question=='identify_roles' else None
            reply=_dispatch_question(phase,audit,advisor,evidence,question,sample,verify_epoch,
                                     verify_vision_column,vision_spend,local_seconds=local_remaining/1000,
                                     remaining_job=getattr(page,'__dict__',{}).get('visual_job_seconds_left'),bands=bands)
            local_deadline.enter_context(ui.map_access_budget(ui.limited_timeout(local_remaining)/1000))
            roles=reply.get('roles') or {}
            need(isinstance(roles,dict),'vision_incomplete_reply')
            if reply['status']=='needs_observation':
                action=roles.get('next_observation')
                audit['followup_action']=action
                result=None
                if action=='move_cursor' and not frames:
                    with _timed(audit,'acquire_ms'):
                        clip=_acquire(page,box,bounds,sample,guard,phase,emit,stack,frames,frame,audit,True)
                    verify_epoch()
                    with _timed(audit,'decode_ms'):
                        raw_price,w1,w2=_roles(frames,clip,bounds[2],receipt['tag_bands'][0],frame,cache,audit)
                        moving=[(m['text'],m['x'],m['y']) for m in frames['y1']['marks'] if m['text']==w1.text]
                        kept=[m for m in labels if tuple(m[:3]) not in moving]
                        fresh={}
                        result=axis_scale_live(frame,box,bounds,kept,reference=reference,cache=cache,
                            pointer_y=sample['pointer_y'],observe=fresh.update,sidebar_levels=sidebar_levels,
                            timeout=ui.limited_timeout(1000*TIMEOUT)/1000)
                        audit['ocr_calls']+=fresh.get('ocr_calls',0)
                        if not result and eligible(frame,box,bounds,fresh):
                            result=local_proof(frame,box,bounds,fresh,audit=optics,**proof_options)
                        if result:
                            need(_agree(number(result[0]),number(raw_price)),'motion_stationary_tag_disagrees')
                            _confirm_cursor_scale(frames,w1,w2,result)
                            audit['cursor_values']=[w1.text,w2.text]
                elif action=='read_column_value':
                    with _timed(audit,'acquire_ms'):
                        explicit=_explicit_column_value(page,box,bounds,sample,guard,audit)
                    if explicit is not None:
                        verify_epoch()
                        need(reference is None or _agree(number(explicit),number(reference)),'visual_explicit_price_disagrees')
                        # A native labelled value may corroborate the printed precision;
                        # it never replaces an unproved tag, cursor role, or physical scale.
                        if mark is None:
                            result=local_proof(frame,box,bounds,receipt,audit=optics,
                                               **dict(proof_options,reference=explicit))
                need(result is not None,'vision_observation_inconclusive')
                verify_vision_column()
                return publish(result,'source_followup_observation')
            need(roles.get('witness')==('fixed_tag_and_moving_cursor' if question=='identify_roles' else 'line_to_tag'),
                 'vision_source_unconfirmed')
            with _timed(audit,'decode_ms'):
                confirmed_receipt=receipt
                if question=='identify_roles':
                    native=_nominated_motion_axis(frames,frame,box,bounds,clip,receipt,mark,labels,sample,
                                                   cache,reference,sidebar_levels,roles)
                    if native:
                        result,verified=native
                        audit['ocr_calls']+=verified.get('ocr_calls',0)
                        receipt.update(ticks=verified.get('ticks',[]))
                        return publish(result,'source_corroborated_vision')
                    proposed=roles.get('fixed_tag')
                    _,w1,w2=_corroborate_roles(reply,frames,clip,receipt['tag_bands'][0],proposed)
                    _confirm_original_marker(frames,mark,w1)
                    confirmed_receipt=dict(receipt,direct_marks=[m for m in receipt.get('direct_marks',[])
                        if (m['text'],m['x'],m['y'])!=mark])
                result=adjudicate(frame,box,bounds,confirmed_receipt,roles,clip=clip,audit=optics,**proof_options)
                need(result is not None,'visual_source_precision_unavailable' if optics.get('precision_unavailable')
                     else 'vision_source_unconfirmed')
                if question=='identify_roles':
                    _confirm_cursor_scale(frames,w1,w2,result)
                elif mark is not None:
                    need(_agree(number(result[0]),number(price)),'motion_stationary_tag_disagrees')
                    _confirm_cursor_scale(frames,w1,w2,result)
            ui.limited_timeout(1)
            return publish(result,'source_corroborated_vision')
    except UnverifiedMotion as exc:
        audit['condition']=str(exc)
        receipt['condition']=str(exc)
        if optics.get('precision_unavailable'):
            receipt['native_precision_condition']=optics.get('condition')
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
        for dest,src in [('proof_condition','condition'),('line_row','row'),('verified_line_periods','verified_periods'),
                         ('total_line_periods','full_periods'),('display_precision','display_precision')]:
            if src in optics:audit[dest]=optics[src]
        audit['acquire_ms']=max(0,audit['acquire_ms']-audit['pointer_wait_ms'])
        audit.update(captures=len(frames),elapsed_ms=round(1000*(time.monotonic()-started)))
        emit('stage',audit)
