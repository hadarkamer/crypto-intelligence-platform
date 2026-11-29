"""The browser has no provider credentials. Only its own IPC lane can request a price-role reading."""
import asyncio
import base64
import hashlib
import hmac
from http.client import HTTPException, HTTPSConnection
from io import BytesIO
import json
import os
import time

HOST = 'trade-plan-pad.lovable.app'
PATH = '/api/coinglass-price-labels'
MAX_BODY = 800000
STATES = ('y1','y2','off')


def frame_payload(frames, phase, column):
    """Encode the same inspected chart pixels without browser chrome or image metadata."""
    width,height = frames['off']['image'].size
    if phase not in ('opening','closing') or not 16<width<=450 or not 32<height<=1400:
        return None
    encoded=[]
    for state in STATES:
        im=frames[state]['image']
        if im.size!=(width,height) or im.mode!='RGB':
            return None
        buf=BytesIO()
        im.save(buf,'PNG')
        png=buf.getvalue()
        if not 45<=len(png)<=192*1024:
            return None
        encoded.append(dict(state=state,sha256=hashlib.sha256(png).hexdigest(),
                            png=base64.b64encode(png).decode('ascii')))
    if len({f['sha256'] for f in encoded})!=3:
        return None
    return dict(stage=phase,column=column,width=width,height=height,frames=encoded)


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
        return {'status':'service_unavailable'}
    if not isinstance(evidence, dict) or set(evidence)!= {'stage','column','width','height','frames'}:
        return {'status':'invalid_evidence'}
    job=str(row['id'])
    payload=dict(evidence,job=job,cycle=str(row['fixed_cycle_id']),symbol=row['symbol'],
                 model=row['heatmap_model'],timeframe=row['timeframe'],mode='Coin')
    data=json.dumps(payload,separators=(',',':')).encode()
    if len(data)>MAX_BODY:
        return {'status':'invalid_evidence'}
    binding=hashlib.sha256(data).hexdigest()
    ts=str(int(time.time()))
    mac=hmac.digest(key.encode(),f'coinglass-price-labels-v1\n{ts}\n{binding}'.encode(),'sha256').hex()
    client=HTTPSConnection(HOST,timeout=8)
    try:
        client.request('POST',PATH,body=data,headers={'Content-Type':'application/json',
                       'X-DH-Time':ts,'X-DH-Signature':mac})
        response=client.getresponse()
        raw=response.read(8193)
        if len(raw)>8192 or response.status!=200:
            return {'status':'callback_unavailable'}
        reply=json.loads(raw)
        if any(reply.get(key)!=v for key,v in dict(job=job,cycle=payload['cycle'],binding=binding,
                stage=payload['stage'],column=payload['column']).items()):
            return {'status':'stale_or_unbound_reply'}
        allowed={'assigned','unknown','invalid_evidence','incomplete_reply','provider_unavailable',
                 'service_unavailable','already_reserved_or_budget_exhausted','reservation_unavailable',
                 'budget_insufficient'}
        result={k:reply.get(k) for k in ('status','roles','usage')}
        if result['status'] not in allowed:
            return {'status':'incomplete_reply'}
        print('COINGLASS_PRICE_VISION '+json.dumps(dict(job_id=job,cycle=payload['cycle'],stage=payload['stage'],
              column=payload['column'],binding=binding,status=result['status'],usage=result['usage'])),flush=True)
        return result
    except (HTTPException,ValueError,OSError,TimeoutError):
        return {'status':'callback_unavailable'}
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
