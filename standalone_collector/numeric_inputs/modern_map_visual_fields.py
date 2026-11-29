"""Acquire a public source card or level row and verify a proposed reading against native labelled text."""
from contextlib import contextmanager
from datetime import datetime, timezone

from PIL import Image

import modern_map_axis_motion as motion
from modern_map_overview import _READ, parse_overview
from modern_map_visual_intervention import protected_capture

# Only this inventory of labelled public source cards is eligible. A level with
# an unrecognised layout must still expose either labelled price/amount/distance
# cells or a later independently readable native row before it can be published.
CAPTIONS = {
    'raw_total':'Open liquidation levels (total)', 'raw_above_total':'Shorts (above price)',
    'raw_below_total':'Longs (below price)', 'raw_price_step':'Price step / column period',
    'raw_column_period':'Price step / column period','raw_realized_total':'Liquidated in 24h',
    'raw_realized_longs':'of which longs / shorts','raw_realized_shorts':'of which longs / shorts',
    'source_time':'Updated',
}

_PUBLIC_REGION = r"""({caption,rows}) => {
  const privateUI='form,header,footer,nav,iframe,dialog,[role=dialog],a,button,input,textarea,[contenteditable=true]';
  const visible=e=>e?.getClientRects().length && !e.closest(privateUI) &&
    e.checkVisibility?.({checkOpacity:true,checkVisibilityCSS:true})!==false;
  const norm=t=>String(t||'').trim().replace(/\s+/g,' ');
  const num='(?:\\d{1,3}(?:,\\d{3})+|\\d+)(?:\\.\\d+)?';
  const token=new RegExp('^(?:\\$?\\s*[+−-]?'+num+'\\s*[KMBT%]?|\\d{2}:\\d{2}|\\d+\\s*(?:sec(?:ond)?s?|min(?:ute)?s?|hours?|days?|[smhd]))$','i');
  const kindLabel={level_price:/^(?:level )?price$/i,level_amount:/^(?:level )?(?:amount|liquidity|value)$/i,
                   level_distance:/^(?:relative |price )?distance(?: %)?$/i};
  function words(el){
    const out=[];
    const walker=document.createTreeWalker(el,NodeFilter.SHOW_TEXT);
    while(walker.nextNode()){
      const node=walker.currentNode, value=norm(node.nodeValue);
      if(!visible(node.parentElement)||!value)continue;
      const range=document.createRange();range.selectNode(node);
      const r=range.getBoundingClientRect(), owner=node.parentElement;
      let label=norm(owner.getAttribute('data-field')||owner.getAttribute('aria-label'));
      const cell=owner.closest('td');
      if(!label && cell?.closest('table')?.tHead){
        const heads=cell.closest('table').tHead.rows;
        label=norm(heads[heads.length-1]?.cells[cell.cellIndex]?.innerText)
      }
      const kind=Object.keys(kindLabel).find(k=>kindLabel[k].test(label))||null;
      out.push({text:value,kind,left:r.left,top:r.top,right:r.right,bottom:r.bottom});
    }
    return out;
  }
  const nodes=[...document.querySelectorAll('[data-lv]')].filter(e=>visible(e)&&
    ![...e.querySelectorAll('[data-lv]')].some(visible));
  let targets=[];
  if(caption===null){
    // Structured cells can use a different ordering. Never interpret an extra
    // unaccounted numeric token as decoration on a completed liquidity row.
    targets=nodes.filter(e=>{
      const parts=words(e).map(w=>w.text).filter(x=>token.test(x)).join(' ');
      return !rows.some(r=>r.map(norm).join(' ')===parts)
    });
  }else{
    for(const e of document.querySelectorAll('span,div,p,b,small,dt,th,time,strong')){
      if(!visible(e)||e.childElementCount||!(caption==='Updated'?/^Updated\b/i.test(norm(e.innerText)):norm(e.innerText)===caption))continue;
      const el=caption==='Updated'?e:e.parentElement;
      if(el && !targets.includes(el))targets.push(el);
    }
  }
  if(targets.length!==1)return null;
  const el=targets[0], r=el.getBoundingClientRect();
  if(el.querySelector(privateUI)||r.width<10||r.height<5||r.width>900||r.height>500||
     r.top<0||r.left<0||r.right>innerWidth||r.bottom>innerHeight)return null;
  // Only surface market digits, named roles and an exact source caption.
  let remainder=norm(el.innerText);
  if(caption)remainder=remainder.replace(caption,'');
  remainder=remainder.replace(/(?:liquidity|level|price|amount|value|distance|seconds?|minutes?|hours?|days?|sec|min)/ig,'');
  if(/[^\s\d.\/$+%,:−\-KMBTsmhd]/i.test(remainder))return null;
  for(const fx of [.05,.35,.65,.95])for(const fy of [.1,.5,.9]){
    const hit=document.elementFromPoint(r.left+fx*r.width,r.top+fy*r.height);
    if(!hit||!(el.contains(hit)||hit===el))return null;
  }
  for(const other of document.body.querySelectorAll('*')){
    if(other===el||el.contains(other)||other.contains(el)||!other.checkVisibility?.({checkOpacity:true,checkVisibilityCSS:true}))continue;
    const s=other.getBoundingClientRect();
    if(s.left<r.right&&s.right>r.left&&s.top<r.bottom&&s.bottom>r.top)return null;
  }
  const rect=[Math.ceil(r.left),Math.ceil(r.top),Math.floor(r.right)-Math.ceil(r.left),Math.floor(r.bottom)-Math.ceil(r.top)];
  return {rect,words:words(el).filter(x=>token.test(x.text)),row:nodes.indexOf(el),count:nodes.length};
}"""


def field_capture(page,side):
    fields=list(side.get('ambiguous_fields',()))+list(side.get('missing_fields',()))
    missing=next((k for k in fields if k in CAPTIONS), None)
    # Prefer the failed level container over unrelated optional source cards.
    if side.get('unreadable_sidebar_containers') or 'sidebar_levels' in side.get('ambiguous_fields',()):
        missing=None
    options=dict(caption=CAPTIONS.get(missing),rows=side.get('raw_sidebar_rows',[]))
    return options,page.evaluate(_PUBLIC_REGION,options)


@contextmanager
def field_frame(page,side,guard):
    options,region=field_capture(page,side)
    motion.need(region and min(region['rect'][2:])>0,'visual_public_source_field_unavailable')
    x,y,w,h=region['rect']
    with protected_capture(page,(x,y,w,h),guard) as native:
        motion.need(page.evaluate(_PUBLIC_REGION,options)==region,'visual_source_field_changed')
        # Pad tiny rows *inside* the output image; never include adjacent account
        # or navigation pixels just to meet transport size limits.
        ratio=min(1,450/w)
        scaled_w,scaled_h=round(w*ratio),round(h*ratio)
        width,height=max(17,scaled_w),max(33,scaled_h)
        with Image.new('RGB',(width,height)) as output, native.resize((scaled_w,scaled_h)) as scaled:
            output.paste(scaled,(0,0))
            yield {'off':{'image':output}}, (options,region,ratio,(width,height))


def read_field_marks(page,roles,ctx,audit,validate):
    options,region,ratio,(w,h)=ctx
    if page.evaluate(_PUBLIC_REGION,options)!=region:return None
    x,y=region['rect'][:2]
    found={}
    for value in roles.get('marks',()):
        if value.get('frame')!='off':return None
        n,t=value['kind'],value.get('text')
        if not isinstance(t,str) or n in found:return None
        px,py=x+value['x']*(w-1)/1000/ratio,y+value['y']*(h-1)/1000/ratio
        matches=[s for s in region['words'] if s['text']==t and s['left']-1<=px<=s['right']+1 and s['top']-1<=py<=s['bottom']+1]
        if len(matches)!=1:return None
        if region['row']>=0 and matches[0]['kind']!=n:return None
        found[n]=t
    if not found:return None
    batch=page.evaluate(_READ)
    audit['independent_source']='labelled_native_source_field'
    if region['row']>=0:
        if set(found)!={'level_price','level_amount','level_distance'} or batch['unreadable_rail']!=1:return None
        if len(region['words'])!=3 or len(batch['rail'])!=region['count']-1:return None
        batch['rail'].insert(region['row'],[found[k] for k in ('level_price','level_amount','level_distance')])
        batch['unreadable_rail']=0
    # A typed native source card can recover while the request is in flight.
    # Use only the source's validated card; a model cannot assign a missing
    # denominator, side, currency or source timestamp on its own.
    side=parse_overview(batch,datetime.now(timezone.utc))
    if region['row']<0:
        possibles={str(i) for k,vals in side.get('display_values',{}).items() if CAPTIONS.get(k)==options['caption'] for i in vals}
        if not possibles or not set(found.values()).issubset(possibles):return None
    validate(side)
    return side
