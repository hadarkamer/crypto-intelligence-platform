"""One-shot evidence transport for the chart-only Decision Hub callback."""
import base64
import hashlib
import json
from io import BytesIO
from unittest import TestCase
from unittest.mock import patch

from PIL import Image
from modern_map_vision import callback_timeout, frame_payload, server_read

COLUMN = '2026-11-29T09:40:00+00:00'
ROW = {'id':'550e8400-e29b-41d4-a716-446655440001',
       'fixed_cycle_id':'550e8400-e29b-41d4-a716-446655440002',
       'symbol':'BTC', 'heatmap_model':1, 'timeframe':'24H'}


class VisualQuestionWire(TestCase):
    def setUp(self):
        self.frames = {state: {'image':Image.new('RGB',(24,40),(i*31,12,24))}
                       for i,state in enumerate(('y1','y2','off'))}
        self.frame = frame_payload(self.frames, 'opening', COLUMN, question='trace_line')

    def test_single_static_or_distinct_motion_frames_with_no_metadata(self):
        self.frames['off']['image'].info['Comment'] = 'must not travel'
        static = frame_payload(self.frames, 'closing', COLUMN, question='read_tag')
        self.assertEqual([frame['state'] for frame in static['frames']], ['off'])
        png = base64.b64decode(static['frames'][0]['png'])
        self.assertEqual(Image.open(BytesIO(png)).info, {})
        self.assertEqual(static['frames'][0]['sha256'], hashlib.sha256(png).hexdigest())
        self.assertIsNone(frame_payload({'off':self.frames['off']}, 'opening', COLUMN,
                                        question='identify_roles'))
        self.assertIsNone(frame_payload(self.frames, 'opening', COLUMN, question='arbitrary'))
        self.frames['y2'] = self.frames['y1']
        self.assertIsNone(frame_payload(self.frames, 'opening', COLUMN, question='identify_roles'))

    def exchange(self, change, evidence=None, *, omit=()):
        evidence = evidence or self.frame
        calls = []
        class Client:
            def __init__(self, host, timeout):
                assert host == 'trade-plan-pad.lovable.app' and timeout == callback_timeout(evidence['question'])
            def request(self, method, path, body, headers):
                data = json.loads(body)
                assert method == 'POST' and data['question'] == evidence['question']
                calls.append(1)
                self.reply = {k:data[k] for k in ('job','cycle','question','stage','column')}
                self.reply.update(binding=hashlib.sha256(body).hexdigest(), status='unknown',
                                  provider_request_id='req_test',elapsed_ms=237,
                                  http_status=200,model='gpt-5.4-mini-2026-03-17', roles=None)
                if 'source_time' in data:
                    self.reply.update(source_time=data['source_time'],issue=data.get('issue'))
                self.reply.update(change)
                for key in omit:
                    del self.reply[key]
            def getresponse(self):
                return type('Receipt', (), {'status':200,'read':lambda _, n: json.dumps(self.reply).encode()})()
            def close(self):
                pass
        with patch('modern_map_vision.HTTPSConnection', Client), patch.dict('os.environ', {
            'COINGLASS_COLLECTOR_TOKEN':'test-only-no-secret-0000000000000000'}):
            result = server_read(ROW, evidence)
        self.assertEqual(calls, [1])
        return result

    def test_static_receipt_is_bound_to_exact_images_question_stage_and_column(self):
        result = self.exchange({})
        self.assertEqual((result['status'],result['provider_request_id'],result['elapsed_ms']),
                         ('unknown','req_test',237))
        for change in ({'question':'identify_roles'},{'stage':'closing'},{'column':'earlier'},{'binding':'f'*64}):
            self.assertEqual(self.exchange(change), {'status':'stale_or_unbound_reply'})

    def test_budget_and_provider_errors_are_not_interpreted_as_visual_failures(self):
        for status in ('provider_rate_limited','provider_quota','budget_exhausted','job_already_reserved',
                       'provider_timeout','receipt_unavailable'):
            self.assertEqual(self.exchange({'status':status})['status'], status)

    def test_uncalibrated_axis_requires_protected_pixels_not_solved_column(self):
        single = {'off': self.frames['off']}
        payload = frame_payload(single, 'opening', None, 'calibrate_axis',
                                source_time=None, issue='tick_occluded', actions=['widen_chart_region'])
        self.assertEqual(payload['column'], None)
        self.assertEqual(payload['source_time'], None)
        self.assertEqual(payload['frames'][0]['state'], 'off')
        result = self.exchange({}, payload)
        self.assertEqual(result['issue'], 'tick_occluded')
        rebuilt = dict(reversed(payload.items()))
        rebuilt['frames'] = [dict(reversed(f.items())) for f in payload['frames']]
        self.assertEqual(self.exchange({}, rebuilt)['binding'], result['binding'])
        for key in ('column','source_time','issue','job','stage','binding'):
            self.assertEqual(self.exchange({}, payload, omit=[key])['status'], 'stale_or_unbound_reply')
        for change in ({'source_time':COLUMN}, {'column':COLUMN}, {'issue':'different_stage'}):
            self.assertEqual(self.exchange(change, payload)['status'], 'stale_or_unbound_reply')
        for actions in (['goto'],['move_cursor','move_cursor'],[{}]):
            self.assertIsNone(frame_payload(single, 'opening', None, 'calibrate_axis', actions=actions))
        self.assertIsNone(frame_payload(single, 'opening', None, 'calibrate_axis', issue='read: 1,624'))

    def test_movement_time_and_level_frames_do_not_leak_off_scope_content(self):
        probes = dict(zip(('early','last','off'),self.frames.values()))
        sample = frame_payload(probes,'closing',None,'read_column',source_time=COLUMN,actions=['move_cursor'])
        self.assertEqual([f['state'] for f in sample['frames']], list(probes))
        self.assertIsNone(frame_payload(probes,'closing',COLUMN,'read_levels'))
        probe = {'probe': self.frames['off']}
        for question in ('read_column','read_levels','locate_plot'):
            sample = frame_payload(probe, 'closing', COLUMN, question, actions=[])
            self.assertEqual([f['state'] for f in sample['frames']], ['probe'])
        self.assertIsNone(frame_payload(probe,'opening',None,'calibrate_axis'))
