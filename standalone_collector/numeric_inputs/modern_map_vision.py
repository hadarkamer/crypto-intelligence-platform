"""The browser has no provider credentials. Its job-scoped IPC lane can request a reading of protected source pixels."""
import asyncio
import base64
import hashlib
import hmac
from http.client import HTTPException, HTTPSConnection
from io import BytesIO
import json
import os
import re
import time

HOST = 'trade-plan-pad.lovable.app'
PATH = '/api/coinglass-price-labels'
MAX_BODY = 800000
CALLBACK_TIMEOUT_SECONDS = 8
STATES = ('y1','y2','off')
QUESTIONS = {'trace_line': ('off',), 'read_tag': ('off',), 'identify_roles': STATES}


CHART_QUESTIONS = frozenset(('calibrate_axis','read_column','read_levels','locate_plot'))
ACTIONS = frozenset(('move_cursor','read_column_value','widen_chart_region'))

def callback_timeout(question):
    return 16 if question in CHART_QUESTIONS else CALLBACK_TIMEOUT_SECONDS

def frame_payload(frames, phase, column, question=None, *, source_time=None, actions=(), issue=None, bands=None):
    """Encode the same inspected chart pixels without browser chrome or image metadata."""
    if question in CHART_QUESTIONS:
        states = tuple(frames)
        modes = [('off',)]
        if question != 'calibrate_axis':
            modes.append(('probe',))
        if question == 'read_column':
            modes.append(('early','last','off'))
        if states not in modes or not isinstance(actions,(tuple,list)) or not all(isinstance(a,str) and a in ACTIONS for a in actions) or len(set(actions)) != len(actions):
            return None
        if issue is not None and (not isinstance(issue,str) or not re.fullmatch(r'[a-z][a-z0-9_]{0,79}',issue)):
            return None
    elif question is None or question in QUESTIONS:
        states = QUESTIONS[question] if question else STATES
    else:
        return None
    if not all(state in frames and 'image' in frames[state] for state in states):
        return None
    width,height = frames[states[0]]['image'].size
    if phase not in ('opening','closing') or not 16<width<=450 or not 32<height<=1400:
        return None
    encoded=[]
    for state in states:
        im=frames[state]['image']
        if im.size!=(width,height) or im.mode!='RGB':
            return None
        buf=BytesIO()
        if bands is None:
            im.save(buf,'PNG')
        else:
            from PIL import ImageDraw
            # Only the provider's copy is annotated. Native validation uses the original pixels.
            with im.copy() as marked:
                draw=ImageDraw.Draw(marked)
                for letter,(a,b) in zip('ABC',bands):
                    midpoint=(a+b)//2
                    draw.rectangle((0,midpoint-6,12,midpoint+6),fill='#122437')
                    draw.text((2,midpoint-5),letter,fill='#ffffff')
                    draw.line((13,midpoint,18,midpoint),fill='#ffffff')
                marked.save(buf,'PNG')
        png=buf.getvalue()
        if not 45<=len(png)<=192*1024:
            return None
        encoded.append(dict(state=state,sha256=hashlib.sha256(png).hexdigest(),
                            png=base64.b64encode(png).decode('ascii')))
    if len({f['sha256'] for f in encoded}) != len(states):
        return None
    result = dict(stage=phase,column=column,width=width,height=height,frames=encoded)
    if question is not None:
        result['question'] = question
    if bands is not None:
        if question != 'identify_roles':
            return None
        result['bands'] = bands
    if question in CHART_QUESTIONS:
        result.update(source_time=source_time,actions=list(actions))
        if issue is not None:
            result['issue']=issue
    return result


async def ask_parent(reader, writer, evidence):
    """Use a bounded length-prefixed payload without raising the 4096-byte control line limit."""
    data=json.dumps(evidence,separators=(',',':')).encode()
    if len(data)>MAX_BODY:
        return {'status':'invalid_evidence'}
    writer.write(json.dumps(['vision',len(data)]).encode()+b'\n'+data)
    await writer.drain()
    line=await reader.readline()
    if not line:
        raise EOFError('cycle_channel_closed')
    return json.loads(line)


def server_read(row, evidence):
    key=os.getenv('COINGLASS_COLLECTOR_TOKEN','')
    if len(key)<32:
        return {'status':'callback_key_missing', 'delivery_state':'not_dispatched_by_this_request'}
    keys = {'stage','column','width','height','frames'}
    if not isinstance(evidence,dict):
        return {'status':'invalid_evidence'}
    question = evidence.get('question')
    if question in CHART_QUESTIONS:
        keys.update(('question','source_time','actions'))
        variants=(keys,keys|{'issue'})
    else:
        variants=(keys,keys|{'question'},keys|{'question','bands'} if question=='identify_roles' else keys)
    if set(evidence) not in variants or (question is not None and question not in QUESTIONS and question not in CHART_QUESTIONS):
        return {'status':'invalid_evidence'}
    job=str(row['id'])
    payload=dict(evidence,job=job,cycle=str(row['fixed_cycle_id']),symbol=row['symbol'],
                 model=row['heatmap_model'],timeframe=row['timeframe'],mode='Coin')
    data=json.dumps(payload,separators=(',',':'),sort_keys=question in CHART_QUESTIONS).encode()
    if len(data)>MAX_BODY:
        return {'status':'invalid_evidence'}
    binding=hashlib.sha256(data).hexdigest()
    ts=str(int(time.time()))
    mac=hmac.digest(key.encode(),f'coinglass-price-labels-v1\n{ts}\n{binding}'.encode(),'sha256').hex()
    client=HTTPSConnection(HOST,timeout=callback_timeout(question))
    try:
        client.request('POST',PATH,body=data,headers={'Content-Type':'application/json',
                       'X-DH-Time':ts,'X-DH-Signature':mac})
        response=client.getresponse()
        raw=response.read(8193)
        if response.status in (400, 401, 403):
            return {'status': 'invalid_evidence' if response.status == 400 else 'callback_unauthorized',
                    'binding':binding, 'delivery_state':'not_dispatched_by_this_request'}
        if len(raw)>8192 or response.status!=200:
            return {'status':'callback_unavailable', 'binding':binding, 'delivery_state':'delivery_unconfirmed'}
        reply=json.loads(raw)
        expected = dict(job=job, cycle=payload['cycle'], binding=binding,
                        stage=payload['stage'], column=payload['column'])
        if 'question' in evidence:
            expected['question'] = evidence['question']
        if question in CHART_QUESTIONS:
            expected.update(source_time=evidence['source_time'],issue=evidence.get('issue'))
        if not isinstance(reply, dict) or any(k not in reply or reply[k] != v for k,v in expected.items()):
            return {'status':'stale_or_unbound_reply'}
        allowed = {'assigned','unknown','needs_observation','invalid_evidence','incomplete_reply',
                   'provider_unavailable','provider_timeout','provider_rate_limited','provider_quota',
                   'service_unavailable','already_reserved_or_budget_exhausted','reservation_unavailable',
                   'budget_insufficient','budget_exhausted','job_already_reserved','receipt_unavailable',
                   'provider_credentials_missing','provider_unauthorized','provider_output_limit',
                   'prior_dispatch_unconfirmed'}
        if reply.get('status') not in allowed:
            return {'status':'incomplete_reply'}
        result = {k: reply.get(k) for k in ('status', 'roles', 'usage')}
        if 'question' in evidence:
            result.update(expected)
            for k in ('model','elapsed_ms','http_status','provider_request_id','slot','reserved_micro_usd',
                      'request_started_at','response_received_at','delivery_state'):
                result[k] = reply.get(k)
        print('COINGLASS_PRICE_VISION '+json.dumps(dict(expected,job_id=job,status=result['status'],usage=result['usage'],
              elapsed_ms=reply.get('elapsed_ms'),http_status=reply.get('http_status'))),flush=True)
        return result
    except TimeoutError:
        return {'status':'callback_timeout', 'binding':binding, 'delivery_state':'delivery_unconfirmed'}
    except (HTTPException,ValueError,OSError):
        return {'status':'callback_unavailable', 'binding':binding, 'delivery_state':'delivery_unconfirmed'}
    finally:
        client.close()


async def answer_lane(reader, writer, row, length, send=server_read):
    if type(length) is not int or not 1<=length<=MAX_BODY:
        raise ValueError('invalid_vision_packet')
    evidence=json.loads(await reader.readexactly(length))
    reply=await asyncio.to_thread(send,row,evidence)
    data=json.dumps(reply,separators=(',',':'),ensure_ascii=False).encode()
    if len(data)>4095:
        data=b'{"status":"incomplete_reply"}'
    writer.write(data+b'\n')
    await writer.drain()
