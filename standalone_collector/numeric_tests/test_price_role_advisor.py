"""A provider transcription is a hypothesis; real receipts still need source evidence."""
import asyncio
import hashlib
import json
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import patch

from PIL import Image
from modern_map_axis_motion import _corroborate_roles, UnverifiedMotion
from modern_map_axis_ocr import PrintedWord
from modern_map_vision import answer_lane, ask_parent, frame_payload, server_read


class PriceRoles(TestCase):
    def setUp(self):
        stationary = PrintedWord('10.5', 5, 19, 8, 4, 99)
        upper = PrintedWord('12.0', 5, 9, 8, 4, 99)
        lower = PrintedWord('8.2', 5, 28, 8, 4, 99)
        self.frames = {}
        for state, word in (('y1',upper),('y2',lower),('off',None)):
            words = [stationary] + ([word] if word else [])
            self.frames[state] = {'words': words, 'marks': [] if not word else
                                  [{'text':word.text,'y':word.mark[2]}],
                                  'point': (0,word.mark[2] if word else 0)}
        self.proposal = {'status':'assigned','roles':{'fixed_tag':'10.5','at_first':'12.0','at_second':'8.2'}}

    def test_explicit_source_movement_and_disjoint_positions(self):
        self.assertEqual(_corroborate_roles(self.proposal,self.frames,(0,0,20,40),(18,22),'10.5')[0],'10.5')
        for explicit in ('10.6',None):
            with self.assertRaises(UnverifiedMotion):
                _corroborate_roles(self.proposal,self.frames,(0,0,20,40),(18,22),explicit)
        self.frames['off']['words'].append(self.frames['y1']['words'][-1])
        with self.assertRaises(UnverifiedMotion):
            _corroborate_roles(self.proposal,self.frames,(0,0,20,40),(18,22),'10.5')

    def test_incorrect_or_unknown_never_promoted(self):
        for obj in ({'status':'unknown'},dict(self.proposal,roles=dict(self.proposal['roles'],at_first='10.5'))):
            with self.assertRaises(UnverifiedMotion):
                _corroborate_roles(obj,self.frames,(0,0,20,40),(18,22),'10.5')


class LaneCallbacks(IsolatedAsyncioTestCase):
    async def test_lane_packet_returns_only_same_typed_job(self):
        frames={state:{'image':Image.new('RGB',(20,40),(i*33,12,24))} for i,state in enumerate(('y1','y2','off'))}
        payload=frame_payload(frames,'opening','2026-11-28T21:57:00+00:00')
        self.assertEqual([f['state'] for f in payload['frames']],['y1','y2','off'])
        request_reader=asyncio.StreamReader()
        response_reader=asyncio.StreamReader()
        class Writer:
            def __init__(self,reader): self.reader=reader
            def write(self,data): self.reader.feed_data(data)
            async def drain(self): pass
        row={'id':'e1a86813-aa30-48be-81c9-8eee61353d4f','fixed_cycle_id':'1ec33631-2527-4907-9350-6db5a7ee92b8',
             'symbol':'BTC','heatmap_model':3,'timeframe':'12H'}
        sent=[]
        class MockHTTPS:
            def __init__(self,*,timeout): pass
            def request(self,method,path,body,headers):
                sent.append(json.loads(body))
                self.reply=dict(job=row['id'],cycle=row['fixed_cycle_id'],stage='opening',
                                column=payload['column'],binding=hashlib.sha256(body).hexdigest(),status='unknown')
            def getresponse(self):
                return type('R',(),{'status':200,'read':lambda _,n:json.dumps(self.reply).encode()})()
            def close(self): pass
        with patch('modern_map_vision.HTTPSConnection',side_effect=lambda host,timeout:MockHTTPS(timeout=timeout)), \
                patch.dict('os.environ',{'COINGLASS_COLLECTOR_TOKEN':'isolated-sentinel-key-only-xxxxxxxx'}):
            task=asyncio.create_task(ask_parent(response_reader,Writer(request_reader),payload))
            op,count=json.loads(await request_reader.readline())
            self.assertEqual(op,'vision')
            await answer_lane(request_reader,Writer(response_reader),row,count)
            self.assertEqual((await task)['status'],'unknown')
        self.assertEqual(len(sent),1)
        self.assertEqual(sent[0]['mode'],'Coin')
