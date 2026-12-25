"""Isolated state/replay checks; no venue calls."""
import json
import unittest
from dataclasses import asdict
from research_hadar_exit_replay import (
    Position, Variant, SOL, LI, R, build_position, confirmation_at, epoch, holiday
)


class ExitReplayTests(unittest.TestCase):
    def test_partial_restart_duplicate_and_remaining_reduce_only(self):
        p = Position(R,'id',100,10,10,102,92,partial=98)
        self.assertEqual(p.step((100,100,97,98),60)[0][0],'PARTIAL')
        self.assertEqual(p.remaining,5)
        p=Position(**json.loads(json.dumps(asdict(p))))
        self.assertEqual(p.step((100,100,97,98),60),[])
        self.assertTrue(all(x['reduce_only'] and x['qty']==5 for x in p.protection()))
        self.assertEqual(p.step((98,99,91,92),120)[0][0],'TAKE')
        self.assertEqual(p.remaining,0)
        self.assertEqual(p.protection(),[])
        self.assertEqual(p.step((98,99,91,92),180),[])

    def test_stop_wins_ambiguous_bar(self):
        p=Position(R,'id',100,10,10,102,92,partial=98)
        self.assertEqual([x[0] for x in p.step((100,103,97,98),60)],['STOP'])
        self.assertFalse(p.partial_done)

    def test_lock_takes_effect_next_bar_after_restart(self):
        p=Position(SOL,'id',100,10,10,101,98,98.75,99.65)
        bar=(100,100,98.7,99)
        self.assertEqual(p.step(bar,60),[('LOCK',0.0)])
        self.assertAlmostEqual(p.stop,99.65)
        p=Position(**json.loads(json.dumps(asdict(p))))
        self.assertEqual(p.step(bar,60),[])
        self.assertEqual(p.step((99,99.7,98.7,99.5),120)[0][0],'STOP')

    def test_closer_original_tp_never_extended(self):
        signal={'payload':{'rule_id':LI,'occurrence_id':'x','entry':'100','stop':'101','take_profit':'99.5'}}
        p=build_position(signal,100,60,100,Variant('cap',li_cap=.0125))
        self.assertEqual(p.take,99.5)
        signal['payload']['take_profit']='98'
        p=build_position(signal,100,60,100,Variant('cap',li_cap=.008))
        self.assertAlmostEqual(p.take,99.2)

    def test_new_york_holiday_not_early_close(self):
        self.assertFalse(holiday(epoch('2026-12-25T02:59:00Z')))
        self.assertTrue(holiday(epoch('2026-12-25T05:00:00Z')))
        self.assertFalse(holiday(epoch('2026-12-24T18:00:00Z')))

    def test_confirmation_requires_a_completed_minute_before_original_expiry(self):
        t=int(epoch('2026-12-24T00:00:00Z'))
        sig={'delivered_at':'2026-12-24T00:00:03Z','payload':{'expires_at':'2026-12-24T00:03:00Z'}}
        bars={t:(100,101,100,101),t+60:(101,102,99,100)}
        self.assertEqual(confirmation_at(sig,bars),t+120)
        sig['payload']['expires_at']='2026-12-24T00:02:00Z'
        self.assertIsNone(confirmation_at(sig,bars))
        sig['payload']['expires_at']='2026-12-24T00:03:00Z'
        self.assertIsNone(confirmation_at(sig,{t:bars[t]}))

if __name__ == '__main__':
    unittest.main()
