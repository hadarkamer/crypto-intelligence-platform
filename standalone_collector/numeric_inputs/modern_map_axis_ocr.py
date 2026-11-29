"""Read the printed price tag and ticks once, using the bundled English Tesseract."""
import csv
from hashlib import sha256
from itertools import groupby
from collections import Counter
from math import ceil, floor
from statistics import median
from typing import NamedTuple
from io import BytesIO, StringIO
import os
from pathlib import Path
import re
import signal
import subprocess
import time

from PIL import Image, ImageDraw, ImageOps

from modern_map_axis import MAX_TAG_RESIDUAL, axis_scale
from modern_map_evidence import PRICE, number

BINARY = Path(__file__).resolve().parent / 'ocr_runtime' / 'tesseract'
TIMEOUT = 10.0


def _tsv(png, timeout, audit, *, segmentation=11):
    # Only the OCR process is limited. Do not pass the collector's environment
    # (database credentials, session keys, etc.) to the binary.
    command = ['/usr/bin/prlimit', '--as=536870912', '--cpu=8:9', '--', str(BINARY),
               'stdin','stdout','-l','eng','--oem','1','--psm',str(segmentation),
               '-c','tessedit_char_whitelist=0123456789,.','tsv']
    start = time.monotonic()
    audit.update(ocr_calls=audit.get('ocr_calls',0)+1,timeout_ms=round(timeout*1000))
    try:
        with subprocess.Popen(command,stdin=subprocess.PIPE,stdout=subprocess.PIPE,
                              stderr=subprocess.DEVNULL,start_new_session=True,
                              env={'PATH':'/usr/bin:/bin','LANG':'C','OMP_THREAD_LIMIT':'1'}) as proc:
            try:
                output,_=proc.communicate(png,timeout=timeout)
            finally:
                if proc.poll() is None:
                    try:os.killpg(proc.pid,signal.SIGKILL)
                    except ProcessLookupError:pass
                    proc.wait()
                audit['exit_code']=proc.returncode
            if proc.returncode:
                return None,'ocr_process_failed'
            return output.decode('utf8'),''
    except subprocess.TimeoutExpired:
        return None,'ocr_timed_out'
    except (OSError,UnicodeError):
        return None,'ocr_runtime_unavailable'
    finally:
        audit['ocr_elapsed_ms']=audit.get('ocr_elapsed_ms',0)+round((time.monotonic()-start)*1000)


def _market_marks(marks,bounds,end):
    _,top,right,bottom=bounds
    return [(raw,x,y) for raw,x,y,*_ in marks if isinstance(raw,str) and len(raw)<=40
            and re.fullmatch(PRICE,raw) and right<x<end and top<=y<=bottom]


class PrintedWord(NamedTuple):
    text: str
    left: float
    top: float
    width: float
    height: float
    confidence: float

    @property
    def mark(self):
        return (self.text, self.left + self.width / 2, self.top + self.height / 2)


def _ocr_marks(strip,timeout,audit):
    bright=strip.point(lambda v:255 if v>178 else 0)
    flags=(bright.crop((0,y,strip.width,y+1)).histogram()[255]>strip.width*.35 for y in range(strip.height))
    normal=ImageOps.invert(strip)
    for state,rows in groupby(enumerate(flags),key=lambda item:item[1]):
        if not state:continue
        ys=[y for y,_ in rows]
        a,b=ys[0],ys[-1]+1
        if 5<=b-a<=min(45,strip.height*.15):
            x0,_,x1,_=bright.crop((0,a,strip.width,b)).getbbox()
            normal.paste(strip.crop((x0,a,x1,b)),(x0,a))

    bordered=ImageOps.expand(normal,border=4,fill=255)
    enlarged=bordered.resize((bordered.width*4,bordered.height*4),Image.Resampling.LANCZOS)
    with BytesIO() as buf:
        enlarged.save(buf,format='PNG')
        text,error=_tsv(buf.getvalue(),timeout,audit)
    if error:
        return [],error
    return _word_boxes(text,strip.size),''


def _word_boxes(text,size):
    labels=[]
    for word in csv.DictReader(StringIO(text),delimiter='\t',quoting=csv.QUOTE_NONE):
        if word['level']!='5' or not re.fullmatch(PRICE,word['text']) or len(word['text'])>40:continue
        label = PrintedWord(word['text'], int(word['left']) / 4 - 4, int(word['top']) / 4 - 4,
                            int(word['width']) / 4, int(word['height']) / 4, float(word['conf']))
        _, x, y = label.mark
        if 0 <= x < size[0] and 0 <= y < size[1]:
            labels.append(label)
    return labels


def _touches_tag_fragment(word, band, regular_height, image):
    if regular_height is None or word.height >= regular_height / 2 or word.width < 3 * word.height:
        return False
    top, bottom = band
    if top - 1 <= word.mark[2] <= bottom + 1:
        return False  # The tag itself remains subject to ordinary reference checks.
    gap = max(0, top - (word.top + word.height), word.top - (bottom + 1))
    if gap > 1:
        return False
    # Prove the opaque printed tag actually covers this word's horizontal extent.
    # At the nearest interior row the background must span the word, even if
    # the outermost row of the rounded tag is narrower.
    y = min(top + 2, bottom) if word.top < top else max(bottom - 2, top)
    row = [image.getpixel((x, y)) for x in range(max(0, int(word.left)), min(image.width, int(word.left + word.width)))]
    return bool(row) and all(min(rgb) > 178 and max(rgb) - min(rgb) < 12 for rgb in row)


def _covered_punctuation(word, band, image, words):
    """Omit a physically overprinted, uncertain tick. Never repair decimal punctuation."""
    if word.confidence >= 50 or not any(c in word.text for c in ',.'):
        return False
    top, bottom = band
    above = word.mark[2] < top - 1 and word.top + word.height >= top + 1
    below = word.mark[2] > bottom + 1 and word.top <= bottom - 1
    if not (above or below):
        return False
    # This is an interior tick of an otherwise readable scale.
    intact = [w for w in words if w.confidence >= 90 and (w.top + w.height < top - 1 or w.top > bottom + 1)]
    if min(sum(w.mark[2] < top for w in intact),sum(w.mark[2] > bottom for w in intact)) < 2:
        return False
    y = min(top+2, bottom) if above else max(top, bottom-2)
    xs = range(ceil(word.left+2),floor(word.left+word.width-2))
    return len(xs)>=4 and xs[0]>=0 and xs[-1]<image.width and all(_light(image.getpixel((x,y))) for x in xs)


def _cut_tick(word, band, image, height):
    """Require visible glyph strokes terminating against an opaque tag edge."""
    if not height or word.confidence >= 50:
        return False
    upper = word.mark[2] < band[0] - 1 and word.top + word.height >= band[0]
    lower = word.mark[2] > band[1] + 1 and word.top <= band[1] + 1
    if not (upper or lower):
        return False
    edge, step = (band[0], -1) if upper else (band[1], 1)
    xs = range(max(0, ceil(word.left)), min(image.width, floor(word.left + word.width)))
    # Only strokes directly backed by the tag at its boundary can be hidden.
    covered = [x for x in xs if _light(image.getpixel((x, edge))) and
               _light(image.getpixel((x, edge - step)))]
    if not covered or not 0 <= edge + step * ceil(height) < image.height:
        return False
    background = image.getpixel((min(covered), edge + step * ceil(height)))
    if max(background) >= 64:
        return False
    def strokes(offset):
        y = edge + step * offset
        return [x for x in covered if max(image.getpixel((x, y))) - max(background) >= 48]
    touching = set(strokes(1)).intersection(strokes(2))
    # Ink from multiple characters runs into the tag, and the entire visible
    # portion is shorter than the regular printed ticks. A complete short tick
    # and an OCR box that merely overlaps the tag border do not suffice.
    if not touching or max(touching) - min(touching) <= height:
        return False
    return any(not strokes(offset) for offset in range(3, floor(height)))


def _covered_tick_glyph(word, band, image, words):
    """Require a same-rail glyph fragment whose continuing strokes an opaque badge covers."""
    low, high = band
    _, _, y = word.mark
    if low-1 <= y <= high+1:
        return False
    edge, step = (low, 1) if y < low else (high, -1)
    neighbours = [w for w in words if w.confidence >= 90 and
                  (w.top+w.height < low-1 or w.top > high+2)]
    if min(sum(w.mark[2] < low for w in neighbours), sum(w.mark[2] > high for w in neighbours)) < 2:
        return False
    height = ceil(median(w.height for w in neighbours))
    if abs(edge-y) > height or min(edge, image.height-1-edge) < height+2:
        return False
    pixels = image.load()
    before = edge-step*(height+2)
    rim = edge-step
    for other in neighbours:
        xs = range(max(1,ceil(max(word.left,other.left))), min(image.width-1,floor(min(
            word.left+word.width,other.left+other.width))))
        clean = floor(other.top)-2 if step == 1 else ceil(other.top+other.height)+2
        if len(xs) < height or not height+2 <= clean < image.height-height-2:
            continue
        bg = pixels[xs[0],clean]
        if max(bg)>=64 or any(pixels[x,clean]!=bg or pixels[x,before]!=bg for x in xs):
            continue
        def first_ink(start):
            return next((row for row in range(start,start+step*(height+2),step)
                         if any(pixels[x,row]!=bg for x in xs)), None)
        subject, exemplar = first_ink(before), first_ink(clean)
        if subject is None or exemplar is None or abs(rim-subject)<2:
            continue
        shift = exemplar-subject
        # A matching column of the intact glyph continues underneath the first
        # opaque row. Between the words compare original pixels, never their
        # numerical interpretation. Allow an antialiased border at the rim.
        for x in xs:
            if (not _light(pixels[x,edge]) or not _light(pixels[x,edge+step])
                    or pixels[x,rim+shift]==bg or pixels[x,edge+shift]==bg):
                continue
            exposed = range(subject,rim,step)
            if not all(pixels[x,row]==pixels[x,row+shift] for row in exposed):
                continue
            neighbourhood = range(max(xs.start,x-2),min(xs.stop,x+3))
            if (not any(pixels[x,row]!=bg for row in exposed) or
                    not all(pixels[a,row]==pixels[a,row+shift] for a in neighbourhood for row in exposed)):
                continue
            bgx = next((a for a in xs if pixels[a,edge]==pixels[x,edge] and pixels[a,rim+shift]==bg
                        and pixels[a,edge+shift]==bg and all(pixels[a,row]==pixels[a,row+shift] for row in exposed)),None)
            if bgx is None:
                continue
            contrast = [a-b for a,b in zip(pixels[x,rim],pixels[bgx,rim])]
            ink = [a-b for a,b in zip(pixels[x,rim+shift],bg)]
            if any(contrast) and all(0<=a<=b for a,b in zip(contrast,ink)):
                return True
    return False


def _light(rgb):
    return min(rgb)>178 and max(rgb)-min(rgb)<12


def _adjacent_axis_ink(image,right,end,mark,words,height,band):
    """Classify an empty pointer line only when its neighbouring ink belongs to a tick or tag rim."""
    if height is None:
        return None
    _,x,y=mark
    row=round(y)
    if row-2<0 or row+2>=image.height:
        return None
    background=image.getpixel((right+1,row))
    if max(background)>=128:
        return None
    deviations=[(cx,cy) for cy in range(row-2,row+3) for cx in range(right+1,end)
                if image.getpixel((cx,cy)) != background]
    if not deviations or any(cy==row for _,cy in deviations):
        return None
    ys={cy for _,cy in deviations}
    if min(ys)<row<max(ys):
        return None
    # The outside antialias row of the opaque tag can enter the pointer strip.
    # Require one continuous rim backed across its width by the light tag.
    if ys in ({band[0]-1},{band[1]+1}):
        inner=band[0]+2 if band[0]-1 in ys else band[1]-2
        xs=[cx for cx,_ in deviations]
        if len(xs)>(end-right)*.35 and len(xs)==xs[-1]-xs[0]+1 and all(
                _light(image.getpixel((cx,inner))) for cx in xs):
            return 'blank_pointer_row_adjacent_to_tag',None
    if band[0]-3 <= y <= band[1]+3:
        return None
    close=[w for w in words if w.top-2<=y<=w.top+w.height+2 and w.left-2<=x<=w.left+w.width+2]
    if len(close)!=1:
        return None
    w=close[0]
    if w.confidence<90 or w.height<height/2 or w.top<=y<w.top+w.height:
        return None
    if not all(floor(w.left)-1<=cx<=ceil(w.left+w.width) and floor(w.top)<=cy<=ceil(w.top+w.height)
               for cx,cy in deviations):
        return None
    # If ink approaches to one pixel, it must continue into the recognised word.
    side=1 if min(ys)>row else -1
    if row+side in ys:
        for cx,cy in deviations:
            if not any(floor(w.left)<=nx<=ceil(w.left+w.width) and
                       image.getpixel((nx,cy+side))!=background for nx in (cx-1,cx,cx+1)):
                return None
    return 'blank_pointer_row_adjacent_to_tick',w.text


def _tag_ink(image,right,end,band):
    """Find the common light interior. Preserve suspicious geometry for rejection."""
    top,bottom=band
    if bottom-top<9:
        return None
    rows=(top+1,top+2,bottom-2,bottom-1)
    sampled=[{x for x in range(right+1,end) if _light(image.getpixel((x,y)))} for y in rows]
    xs=sorted(set.intersection(*sampled))
    rectangular=bool(xs) and xs[-1]-xs[0]+1==len(xs)
    if not xs:
        xs=sorted(set.union(*sampled))
    if not xs:
        return None
    rect=(xs[0],top+2,xs[-1]+1,bottom-1)
    crop=image.crop(rect).convert('L')
    ink=crop.point(lambda level:255 if level<128 else 0).getbbox()
    if not ink:
        return None
    return rect,crop,ink,rectangular


def _read_tag_word(crop,deadline,audit,cache,tag_key):
    if cache is not None and tag_key in cache:
        return cache[tag_key]
    bordered=ImageOps.expand(crop,border=4,fill=255)
    enlarged=bordered.resize((bordered.width*4,bordered.height*4),Image.Resampling.LANCZOS)
    with BytesIO() as buf:
        enlarged.save(buf,format='PNG')
        remaining=deadline-time.monotonic()
        if remaining<=0:
            return None,'budget_exhausted'
        text,error=_tsv(buf.getvalue(),remaining,audit,segmentation=7)
    w=None
    if not error:
        # Do not discard unrecognized or extra words from the single-line read.
        rows=[v for v in csv.DictReader(StringIO(text),delimiter='\t',quoting=csv.QUOTE_NONE) if v.get('level')=='5']
        boxes=_word_boxes(text,crop.size)
        if len(rows)==1 and len(boxes)==1:
            w=boxes[0]
    if cache is not None:
        cache[tag_key]=(w,error)
    return w,error


def _covers_ink(word,ink):
    return word.confidence>=90 and all(abs(a-b)<=1.5 for a,b in
        zip((word.left,word.top,word.left+word.width,word.top+word.height),ink))


def _refine_partial_tag(image,right,end,band,printed,deadline,audit,cache,key):
    inside=[w for w in printed if band[0]-1<=w.mark[2]<=band[1]+1]
    if len(inside)!=1:
        return None
    partial=inside[0]
    source=_tag_ink(image,right,end,band)
    if not source:
        return None
    (x,y,_,_),crop,ink,rectangular=source
    left,top,stop,bottom=ink
    # Compare printed dark ink with the original word box even when a rounded
    # or truncated prefix could numerically fit the otherwise trustworthy scale.
    missing_left=partial.left-(x+left)>2
    missing_right=x+stop-(partial.left+partial.width)>2
    if not missing_left and not missing_right:
        return None
    tag_key=(key,'tag')
    cached=cache is not None and tag_key in cache
    receipt=dict(partial=partial.text,status='unconfirmed',cache_hit=cached)
    audit['tag_refinement']=receipt
    if not rectangular:
        receipt['status']='tag_shape_unconfirmed'
        return None
    if left==0 or top==0 or stop==crop.width or bottom==crop.height:
        receipt['status']='ink_touches_crop'
        return None
    if missing_left==missing_right or partial.left+partial.width<x+left or partial.left>x+stop:
        return None
    w,error=_read_tag_word(crop,deadline,audit,cache,tag_key)
    if error or w is None:
        receipt['status']=error or 'unconfirmed'
        return None
    if (not _covers_ink(w,ink)
            or not (w.text.startswith(partial.text) if missing_right else w.text.endswith(partial.text))
            or len(w.text)<=len(partial.text)):
        return None
    receipt.update(status='read',text=w.text,confidence=w.confidence)
    return partial,w._replace(left=x+w.left,top=y+w.top)


def _rim_artifact(image, word, band, rect, height):
    """An OCR box can cover a short band of occluded tick ink or a rounded corner."""
    if not height or word.height >= height/2:
        return None
    x1, y1, x2, y2 = rect
    left, top = floor(word.left), floor(word.top)
    right, bottom = ceil(word.left+word.width), ceil(word.top+word.height)
    if min(left,top)<1 or right+1>=image.width or bottom+1>=image.height:
        return None
    pix = image.load()
    for edge, outward in ((band[0],-1),(band[1],1)):
        if not top-1 <= edge <= bottom:
            continue
        if left>=x1 and right<=x2 and word.width>=3*word.height:
            # Strokes in separate columns meet the opaque edge and end in a
            # few rows of exterior ink. A full short tick has no such cutoff.
            xs = range(left,right)
            outside_y = edge+outward*ceil(height)
            if not 0<=outside_y<image.height:
                continue
            base = pix[x1-1,outside_y]
            if max(base)>=128 or not all(_light(pix[x,edge-2*outward]) for x in xs):
                continue
            gap = [x for x in xs if pix[x,edge+outward]==base]
            if not gap:
                continue
            # Against the unlabeled gaps, the exposed glyph strokes must still
            # tint the antialiased rim. Text ending above it has no occlusion proof.
            rim = Counter(pix[x,edge] for x in gap).most_common(1)[0][0]
            ink = [all(a>=b for a,b in zip(pix[x,edge],rim)) and pix[x,edge]!=rim and
                   max(abs(a-b) for a,b in zip(pix[x,edge+outward],base))>32 for x in xs]
            groups = sum(1 for on,_ in groupby(ink) if on)
            if groups>=2 and all(pix[x,edge+outward*ceil(height/2)]==base for x in xs):
                return 'occluded_tick_at_rim'
        if word.width >= height/2:
            continue
        for boundary, direction in ((x1,-1),(x2-1,1)):
            if not left-1 <= boundary <= right:
                continue
            xs = list(range(left-1,right+2))
            ys = list(range(top-1,bottom+2))
            if direction<0: xs.reverse()
            if outward<0: ys.reverse()
            fill, bg = pix[xs[0],ys[0]], pix[xs[-1],ys[-1]]
            if not _light(fill) or max(bg)>=128:
                continue
            # The entire patch must be a continuous outward fade in *both*
            # axes. Detached, enclosed or returning dark strokes are glyphs.
            if all(all(a>=b for a,b in zip(pix[x,y],pix[nx,ny]))
                   for row,y in enumerate(ys) for col,x in enumerate(xs)
                   for nx,ny in ((xs[min(col+1,len(xs)-1)],y),(x,ys[min(row+1,len(ys)-1)]))):
                return 'rounded_badge_corner'
    return None


def _rejected_tag(image, right, end, band, words, deadline, audit, cache, key, *, explicit_reference=None):
    """Read the intact interior once if the primary tag is missing, fragmented or crosses its rim."""
    tags = sorted((w for w in words if band[0]-1 <= w.mark[2] <= band[1]+1), key=lambda w: w.left)
    if len(audit.get('ticks', ())) < 4 or (len(tags) == 1 and tags[0].confidence >= 50):
        return None
    source = _tag_ink(image, right, end, band)
    if not source:
        return None
    (x,y,rx,by), crop, ink, rectangular = source
    left,top,stop,bottom = ink
    if not rectangular or left==0 or top==0 or stop==crop.width or bottom==crop.height:
        return None
    reason = 'tag_words_split' if tags else 'tag_word_missing'
    artifacts = {}
    if len(tags)>1:
        heights = [w.height for w in words if w.top+w.height<band[0]-1 or w.top>band[1]+2]
        if len(heights)>=4:
            for w in tags:
                if (w.left+w.width<=x+left or w.left>=x+stop or
                        w.top+w.height<=y+top or w.top>=y+bottom):
                    kind = _rim_artifact(image,w,band,(x,y,rx,by),median(heights))
                    if kind:
                        artifacts[w] = kind
        retained = [w for w in tags if w not in artifacts]
        if artifacts:
            if len(retained)!=1:
                return None
            reason = 'tag_rim_artifacts'
        elif any(a.left+a.width>b.left for a,b in zip(tags,tags[1:])):
            return None
    if explicit_reference is not None and not artifacts:
        return None
    if len(tags)==1:
        word = tags[0]
        includes_left = word.left < x and word.left + word.width >= x + stop - 1.5
        includes_right = word.left + word.width > rx and word.left <= x + left + 1.5
        if includes_left==includes_right or (word.top>=y and word.top+word.height<=by):
            return None
        reason = 'tag_border_in_word_box'
    tag_key = (key,'tag')
    receipt = dict(reason=reason, status='unconfirmed', cache_hit=cache is not None and tag_key in cache)
    if tags:
        receipt['partial'] = tags[0].text
    audit['tag_refinement'] = receipt
    isolated,error = _read_tag_word(crop,deadline,audit,cache,tag_key)
    if error or isolated is None or not _covers_ink(isolated,ink):
        receipt['status'] = error or 'unconfirmed'
        return None
    text = isolated.text
    if len(tags)==1:
        old = tags[0].text
        changed = [i for i,(a,b) in enumerate(zip(old,text)) if a!=b]
        if len(old)!=len(text) or len(changed)!=1:
            return None
        i = changed[0]
        if not (old[i].isdigit() and text[i].isdigit()):
            return None
        # For an out-of-range primary value only the glyph on the contaminated
        # outside corner is suspect. All the other original characters must agree.
        ticks = [number(t['text'])[0] for t in audit['ticks']]
        if not min(ticks) <= number(old)[0] <= max(ticks) and i!=(0 if includes_left else len(old)-1):
            return None
    elif artifacts:
        # A different independent transcription or incomplete ink never passes.
        if text!=retained[0].text or (explicit_reference is not None and
                                      number(text)[0]!=number(explicit_reference)[0]):
            return None
        audit['tag_rim_artifacts'] = [dict(text=w.text, x=w.mark[1], y=w.mark[2], reason=kind)
                                      for w,kind in artifacts.items()]
    elif tags:
        pieces = ''.join(w.text for w in tags)
        if pieces not in (text, text.replace(',','')) or any(
                w.left + w.width < x + left or w.left > x + stop for w in tags):
            return None
    receipt.update(status='read',text=text,confidence=isolated.confidence)
    return tags, isolated._replace(left=x+isolated.left,top=y+isolated.top), crop


def _outer_digit_is_unique(old,new,where,tag_y):
    # The intact crop supplies the price. Calibration only vetoes other
    # plausible readings of the single digit that differs from the primary.
    i = next(i for i,(a,b) in enumerate(zip(old,new)) if a!=b)
    return not any(d != new[i] and abs(where(float(number(new[:i]+d+new[i+1:])[0]))-tag_y)<=MAX_TAG_RESIDUAL
                   for d in '0123456789')


def _glyph_holes(gray, text, dark_ink):
    """Inspect each separated printed glyph with foreground/background polarities normalized."""
    low, high = gray.getextrema()
    if high - low < 32:
        return {}
    mask = gray.point(lambda p: 255 if (p < (low+high)/2) == dark_ink else 0)
    runs = [list(xs) for ink,xs in groupby(range(mask.width),
            key=lambda x: mask.crop((x,0,x+1,mask.height)).getbbox() is not None) if ink]
    if len(runs) != len(text):
        return {}
    counts = {}
    for i, xs in enumerate(runs):
        glyph = ImageOps.expand(mask.crop((xs[0],0,xs[-1]+1,mask.height)),border=1,fill=0)
        ImageDraw.floodfill(glyph,(0,0),255)
        holes = 0
        while (hole := glyph.tobytes().find(b'\x00')) >= 0:
            ImageDraw.floodfill(glyph,(hole % glyph.width, hole // glyph.width),255)
            holes += 1
        counts[i] = holes
    return counts


def _missing_tag_agrees(image, crop, isolated, ticks, where, tag_y):
    # Without primary glyphs, a neighbouring value can also fit the tag line.
    # Distinguish its last digit using independently labelled glyphs on intact
    # ticks of this same axis. Missing, touching or contradictory shapes fail.
    raw = isolated.text
    value, error = number(raw)
    unit = 2 * error
    if abs(where(float(value + 10*unit))-where(float(value))) <= 2*MAX_TAG_RESIDUAL:
        return False
    neighbours = {str((int(raw[-1])+d) % 10) for d in range(-9,10) if d and
                  value + d*unit >= 0 and abs(where(float(value+d*unit))-tag_y)<=MAX_TAG_RESIDUAL}
    if not neighbours:
        return True
    holes = _glyph_holes(crop,raw,True).get(len(raw)-1)
    if holes is None:
        return False
    witnesses = {digit:set() for digit in neighbours | {raw[-1]}}
    for word in ticks:
        if word.confidence < 90:
            continue
        rect=(floor(word.left)-1,floor(word.top)-1,ceil(word.left+word.width)+1,ceil(word.top+word.height)+1)
        shapes = _glyph_holes(image.crop(rect).convert('L'),word.text,False)
        for i, count in shapes.items():
            if word.text[i] in witnesses:
                witnesses[word.text[i]].add(count)
    return witnesses[raw[-1]] == {holes} and all(witnesses[d] and holes not in witnesses[d] for d in neighbours)


def _pointer_off_blank(image, right, end, y, bounds):
    # A uniform dark patch across the entire axis, centred on the reported
    # pointer, proves that no printed number occupied this row in the capture.
    top, bottom = bounds[1], bounds[3]
    row = round(y)
    if row - 2 < top or row + 2 > bottom:
        return False
    with image.crop((right + 1, row - 2, end, row + 3)) as patch:
        return all(lo == hi and hi < 128 for lo, hi in patch.getextrema())


def _record_mark(mark, reason):
    text, x, y = mark
    return dict(text=text, x=x, y=y, reason=reason)


def axis_scale_live(image,box,bounds,marks,*,reference=None,observe=None,timeout=TIMEOUT,cache=None,pointer_y=None,sidebar_levels=None):
    """Calibrate the pointer-off chart and verify any label reported at the active pointer."""
    start=time.monotonic()
    l,t,r,b=bounds
    end=min(image.width,box[0]+box[2])
    audit=dict(method='dom_canvas',ocr_calls=0,plot_rect=list(bounds),
               raw_direct_reference=reference,condition='axis_geometry_invalid')
    def report(labels):
        return [dict(text=text,x=x,y=y) for text,x,y in labels]
    try:
        if not (0<=l<r<end and end-r>=14 and 0<=t<b<image.height):
            return None
        direct=_market_marks(marks,bounds,end)
        audit['direct_marks']=report(direct)
        fixed = []
        at_pointer = []
        pointer_evidence = []
        for mark in direct:
            if pointer_y is None or abs(mark[2] - pointer_y) > .5:
                fixed.append(mark)
            elif _pointer_off_blank(image, r, end, mark[2], bounds):
                pointer_evidence.append(_record_mark(mark, 'absent_on_pointer_off_axis'))
            else:
                at_pointer.append(mark)
        if pointer_y is not None:
            audit.update(pointer_y=pointer_y, pointer_evidence=pointer_evidence)
        scale=axis_scale(image,box,bounds,fixed,reference=reference,audit=audit,sidebar_levels=sidebar_levels)
        if scale is not None and not at_pointer:
            return scale
        if scale is None and audit['condition'] not in ('reference_missing','ticks_insufficient','tick_span_insufficient'):
            return None
        if end-r>150 or b-t>4096:
            audit['condition']='axis_crop_outside_budget'
            return None
        audit['method']='tesseract'
        strip=image.crop((r+1,t,end,b+1)).convert('L')
        key=(strip.size,sha256(strip.tobytes()).digest()) if cache is not None else None
        if cache is not None and key in cache:
            local,error=cache[key]
            audit['ocr_cache_hit']=True
        else:
            local,error=_ocr_marks(strip,min(TIMEOUT,timeout),audit)
            if cache is not None:
                # Keep one strip per map, including unsuccessful transcriptions.
                # Calibration, reference, direct marks and line still run on every call.
                cache.clear()
                cache[key]=(local,error)
        if error:
            audit['condition']=error
            return None
        words = [word._replace(left=r + 1 + word.left, top=t + word.top) for word in local]
        audit['ocr_marks'] = report(word.mark for word in words)
        band = audit['tag_bands'][0]  # The direct pass already verified a unique band.
        regular_heights = [word.height for word in words if word.top + word.height < band[0] - 1
                           or word.top > band[1] + 2]
        regular_height = median(regular_heights) if len(regular_heights) >= 4 else None
        printed = []
        fragments = []
        for word in words:
            if _touches_tag_fragment(word, band, regular_height, image):
                fragments.append(word._asdict())
            else:
                printed.append(word)
        if fragments:
            audit['tag_occluded_fragments'] = fragments
        for mark in at_pointer:
            raw, x, y = mark
            if band[0] - 1 <= y <= band[1] + 1:
                # At the reference tag the direct number is independent evidence.
                # Keep it so the original reference-conflict check sees both values.
                fixed.append(mark)
                pointer_evidence.append(_record_mark(mark, 'at_reference_tag'))
                continue
            same_row = [w for w in printed if w.top <= y < w.top + w.height
                        and w.left - 2 <= x < w.left + w.width + 2]
            if len(same_row) == 1 and same_row[0].text != raw:
                # Replacing a contradictory pointer label needs a complete and
                # unambiguous printed tick. Low-confidence words can still
                # corroborate the same number; they cannot displace another.
                word = same_row[0]
                if regular_height is None or word.height < regular_height / 2 or word.confidence < 90:
                    same_row = []
            if not same_row:
                neighbour=_adjacent_axis_ink(image,r,end,mark,printed,regular_height,band)
                if neighbour is not None:
                    reason,label=neighbour
                    evidence=_record_mark(mark,reason)
                    if label is not None:
                        evidence['printed']=label
                    pointer_evidence.append(evidence)
                    continue
            if len(same_row) != 1:
                pointer_evidence.append(_record_mark(mark, 'ambiguous_pointer_off_axis'))
                audit['condition'] = 'pointer_price_unverified'
                return None
            shown = same_row[0].text
            reason = 'fixed_label_on_pointer_off_axis' if shown == raw else 'different_label_on_pointer_off_axis'
            pointer_evidence.append(dict(_record_mark(mark, reason), printed=shown))
            # The full printed word already supplies its own centre exactly once.
        deadline=start+min(TIMEOUT,timeout)
        refined=_refine_partial_tag(image,r,end,band,printed,deadline,audit,cache,key)
        if refined is not None:
            partial,full_tag=refined
            printed=[full_tag if w is partial else w for w in printed]
        elif 'tag_refinement' in audit:
            audit['condition']='reference_tag_incomplete'
            return None
        scale=axis_scale(image,box,bounds,[*fixed,*(w.mark for w in printed)],reference=reference,audit=audit,sidebar_levels=sidebar_levels)
        adjusted = None
        if (scale is None and 'tag_refinement' not in audit and
                audit['condition'] in ('reference_missing','reference_conflict','axis_position_conflict','tick_span_insufficient')
                and (reference is None or audit['condition']=='reference_conflict')
                and not any(band[0]-1 <= y <= band[1]+1 for _,_,y in fixed)):
            adjusted = _rejected_tag(image,r,end,band,printed,deadline,audit,cache,key,explicit_reference=reference)
            if adjusted:
                tags, full, crop = adjusted
                printed = [w for w in printed if w not in tags] + [full]
                scale = axis_scale(image,box,bounds,[*fixed,*(w.mark for w in printed)],reference=reference,audit=audit,sidebar_levels=sidebar_levels)
        if scale is None and audit['condition'] in ('tick_span_insufficient','axis_position_conflict'):
            covered = [w for w in printed if _covered_punctuation(w,band,image,printed)
                       or _cut_tick(w,band,image,regular_height) or _covered_tick_glyph(w,band,image,printed)]
            if len(covered)==1:
                omitted=covered[0]
                audit['occluded_ticks']=[dict(zip(('text','x','y'),omitted.mark))]
                printed = [w for w in printed if w is not omitted]
                scale=axis_scale(image,box,bounds,[*fixed,*(w.mark for w in printed)],reference=reference,audit=audit,sidebar_levels=sidebar_levels)
        if scale is not None and adjusted:
            tags, full, crop = adjusted
            if not tags:
                supported = _missing_tag_agrees(image,crop,full, [w for w in printed if w is not full],
                                                scale[1],audit['tag_y'])
            else:
                supported = len(tags)>1 or _outer_digit_is_unique(tags[0].text,full.text,scale[1],audit['tag_y'])
            if not supported:
                audit['tag_refinement']['status']='unconfirmed'
                audit['condition']='reference_tag_ambiguous'
                return None
        return scale
    finally:
        if observe:
            audit['elapsed_ms']=round(1000*(time.monotonic()-start))
            observe(audit)
