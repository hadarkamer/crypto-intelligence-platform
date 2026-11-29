"""Ask about one unresolved rendered field. Source identity and publication remain native checks."""
from contextlib import contextmanager
from hashlib import sha256
from io import BytesIO
import time

from PIL import Image

import modern_map_axis_motion as motion
import modern_map_reader as ui
from model1_execution import StageFailure


def condition(error):
    return getattr(error, 'basic_reason', None) or getattr(error, 'reason', None) or getattr(error, 'code', type(error).__name__)


def visual_failure(exc):
    return (isinstance(exc, StageFailure) and exc.code in ('source_not_readable','source_timeout')
            and not getattr(exc, 'verified_change', None) and not getattr(exc, 'secondary_guard_code', None))


def reject(reason, cause=None):
    error = StageFailure('source_not_readable','hover_evidence_mismatch')
    error.basic_reason = reason
    if cause:
        error.visual_initial_condition = cause
    raise error


def intervene(page, phase, question, issue, initial, *, frame_source, stamp, column, guard, check_column,
              spend, verify, emit, actions=None):
    """Call outside a pointer scope. Only a native verifier can return a replacement."""
    audit = dict(name='basic_'+phase+'_visual_intervention',status='failed',question=question,
                 vision_question=question,initial_condition=initial,source_time=stamp,column_time=column,
                 last_step='prepare_evidence',condition='visual_evidence_unavailable')
    started=time.monotonic()
    try:
        guard()
        motion.need('vision_dispatched' not in spend, 'vision_job_already_reserved')
        advisor = getattr(page,'__dict__',{}).get('price_role_advisor')
        motion.need(advisor,'vision_service_unavailable')
        with frame_source() as (frames,context):
            reply=motion._dispatch_question(phase,audit,advisor,frames,question,{'latest_time':column},guard,
                check_column, spend, source_time=stamp,actions=tuple(actions or ()),issue=issue,
                remaining_job=getattr(page,'__dict__',{}).get('visual_job_seconds_left'),
                local_seconds=2 if phase=='closing' else 4)
            roles=reply.get('roles') or {}
            motion.need(isinstance(roles,dict),'vision_incomplete_reply')
            if reply['status']=='needs_observation':
                action=roles.get('next_observation')
                motion.need(isinstance(action,str) and action in (actions or {}),'vision_unsupported_observation')
                audit.update(last_step='local_observation',action=action)
                result=actions[action](roles,context,audit)
            else:
                audit.update(last_step='independent_verification')
                result=verify(roles,context,audit)
            validation=audit.get('condition')
            if not result and validation!='visual_evidence_unavailable':
                audit['proof_condition']=validation
            motion.need(result is not None,validation if validation!='visual_evidence_unavailable'
                        else 'vision_source_unconfirmed')
            guard()
            audit.update(status='ok',condition='verified',last_step='complete')
            return result
    except motion.UnverifiedMotion as exc:
        audit['condition']=str(exc)
        reject(str(exc),initial)
    except StageFailure as exc:
        audit['condition']=condition(exc)
        raise
    finally:
        audit['elapsed_ms']=round((time.monotonic()-started)*1000)
        emit('stage',audit)


def intersection(a,b):
    x,y,w,h=a
    l,t,r,d=b
    return l<x+w and r>x and t<y+h and d>y


@contextmanager
def evidence_image(image, clip, surface, *, state='off', resize=False, redact=False):
    x,y,w,h=clip
    motion.need(0<=x<x+w<=image.width and 0<=y<y+h<=image.height, 'visual_source_crop_unusable')
    # Refrain from sending any image which includes account or unidentified overlapping UI.
    overlaps=[rect for rect in surface['unknown']+surface['covered'] if intersection(clip,rect)]
    motion.need(redact or not overlaps,'visual_source_crop_obstructed')
    with image.crop((x,y,x+w,y+h)) as crop:
        for left,top,right,bottom in overlaps:
            crop.paste((10,13,18),(max(0,left-x),max(0,top-y),min(w,right-x),min(h,bottom-y)))
        if overlaps:
            motion.need(any(lo!=hi for lo,hi in crop.getextrema()),'visual_source_crop_obstructed')
        if resize and w>450:
            with crop.resize((450,max(1,round(450*h/w))),Image.Resampling.LANCZOS) as small:
                yield {state:{'image':small}},clip
        else:
            yield {state:{'image':crop}},clip


def mark(roles, kind, state='off'):
    values=[m for m in roles.get('marks',()) if isinstance(m,dict) and m.get('kind')==kind and m.get('frame')==state]
    return values[0] if len(values)==1 else None


def chart_digest(image, chart):
    x,y,w,h=chart
    with image.crop((x,y,x+w,y+h)) as native:
        return sha256(native.tobytes()).digest()


def protected_capture(page,rect,guard):
    x,y,w,h=rect
    png=ui.protected_clip(page,dict(x=x,y=y,width=w,height=h),guard)
    with Image.open(BytesIO(png)) as pic:
        motion.need(pic.size==(w,h),'visual_source_crop_size_changed')
        return pic.convert('RGB')


def native_plot(page,chart,original,guard,roles=None):
    """Fresh protected pixels can independently confirm or refute proposed corners."""
    with protected_capture(page,chart,guard) as crop:
        try:
            actual=ui.dark_bounds(crop,(0,0,*crop.size))
        except StageFailure as exc:
            if not visual_failure(exc):raise
            # When a new palette obscures native purple, the explicitly designated
            # plotting rectangle is a different source witness from pixel color.
            rect=page.evaluate('''box=>{
              const [x,y,w,h]=box;
              const rects=[...document.querySelectorAll('[data-plot-area],svg rect[aria-label="Plot area"]')]
                .filter(e=>e.checkVisibility?.({checkOpacity:true,checkVisibilityCSS:true})!==false)
                .map(el=>el.getBoundingClientRect())
                .filter(r=>r.width>=.6*w && r.height>=.55*h && r.left>=x && r.right<=x+w &&
                           r.top>=y && r.bottom<=y+h)
                .map(r=>[Math.round(r.left-x),Math.round(r.top-y),Math.ceil(r.right-x)-1,Math.ceil(r.bottom-y)-1]);
              return rects.length===1?rects[0]:null;
            }''',list(chart))
            if not rect:return None
            actual=tuple(rect)
        if roles is not None:
            for kind,point in [('plot_top_left',actual[:2]),('plot_bottom_right',actual[2:])]:
                found=mark(roles,kind)
                if not found:return None
                if any(abs(found[k]*(dim-1)/1000-p)>1+dim/1000
                       for k,dim,p in zip(('x','y'),crop.size,point)):
                    return None
        # Regions are read from the original phase image. A later ready plot
        # must first replace the whole phase, never be grafted on old pixels.
        if chart_digest(original,chart)!=chart_digest(crop,(0,0,*crop.size)):
            reject('visual_plot_changed_during_recheck')
        return tuple(p+chart[i%2] for i,p in enumerate(actual))
