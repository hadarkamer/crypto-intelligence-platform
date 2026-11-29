"""Adversarial checks of the independent, post-rejection raster proof."""
from copy import deepcopy
import unittest
from unittest.mock import patch

from PIL import Image, ImageDraw

import modern_map_visual_proof as proof


class VisualPriceProof(unittest.TestCase):
    def setUp(self):
        self.frame = Image.new('RGB',(410,270),(20,20,20))
        draw = ImageDraw.Draw(self.frame)
        self.bounds = (10,20,325,239)
        self.box = (10,20,395,220)
        self.clip = (25,20,380,220)
        palette = [(20,12,60),(50,91,80),(15,100,120),(68,3,85)]
        for x in range(10,325):
            base = palette[(x-10)//70 % len(palette)]
            draw.line((x,20,x,239),fill=base)
            if (x-10)%8 < 4:
                self.frame.putpixel((x,128),tuple(round(.4*v+.6*190) for v in base))
        draw.rounded_rectangle((329,118,398,137),radius=2,fill=(241,241,241))
        draw.text((335,121),'160',fill=(14,13,12))
        ticks = [dict(text=str(p), y=288-p) for p in (260,220,200,180,140,120,80,60)]
        self.receipt = dict(plot_rect=list(self.bounds),tag_bands=[[118,137]],
                            ticks=ticks,reference_candidates=['160'],
                            ocr_marks=[dict(text='160',x=344,y=128)],direct_marks=[])
        self.roles = dict(status='assigned',fixed_tag='160',witness='line_to_tag',tag_y=491)

    def read(self,roles=None):
        return proof.adjudicate(self.frame,self.box,self.bounds,self.receipt,roles or self.roles,
                                clip=self.clip)

    def test_source_and_late_mapping(self):
        self.assertTrue(proof.eligible(self.frame,self.box,self.bounds,self.receipt))
        verified = self.read()
        self.assertEqual(verified[0],'160')
        self.assertEqual(verified[1](160),128)
        for code,value in [('fixed_tag','161'),('fixed_tag','160.0'),('tag_y',100),
                           ('witness','readable'),('status','unknown')]:
            with self.subTest(code=code,value=value):
                self.assertIsNone(self.read(self.roles | {code:value}))

    def test_source_trace_must_reach_rail(self):
        # Remove the final complete native dash. Keep the badge and almost
        # all of the same representative line (including the model's cue).
        for x in range(314,318):
            self.frame.putpixel((x,128),self.frame.getpixel((x,129)))
        self.assertIsNone(self.read())

    def test_multi_badge_nomination(self):
        # Two fully visible axis labels. Only one is attached to the line.
        ImageDraw.Draw(self.frame).rounded_rectangle((329,155,398,174),radius=2,fill=(241,241,241))
        ImageDraw.Draw(self.frame).text((335,158),'123',fill=(14,13,12))
        self.receipt['tag_bands'].append([155,174])
        self.receipt['ocr_marks'].append(dict(text='123',x=344,y=165))
        self.receipt.pop('reference_candidates')
        self.assertTrue(proof.eligible(self.frame,self.box,self.bounds,self.receipt))
        self.assertIsNone(proof.local_proof(self.frame,self.box,self.bounds,self.receipt))
        verified = self.read()
        self.assertEqual(verified[0],'160')
        self.assertIsNone(self.read(self.roles | dict(tag_y=660,fixed_tag='123')))
        glyph = proof.glyph_template(self.frame,self.box,self.bounds,self.receipt,'160',tag_band=[118,137])
        self.assertEqual(proof.recheck_template(self.frame,self.box,self.bounds,self.receipt,glyph)[0],'160')

    def test_exceptional_rail_ocr_only_once_for_identical_pixels(self):
        ImageDraw.Draw(self.frame).rounded_rectangle((329,155,398,174),radius=2,fill=(241,241,241))
        ImageDraw.Draw(self.frame).text((335,158),'123',fill=(14,13,12))
        receipt = self.receipt | dict(tag_bands=[[118,137],[155,174]],condition='tag_missing_or_ambiguous',
                                      ocr_marks=[],ocr_calls=0)
        with patch.object(proof,'_ocr_marks',return_value=([],'')) as read:
            cache = {}
            for _ in range(2):
                proof.prepare_visual_receipt(self.frame,self.box,self.bounds,receipt,timeout=1,cache=cache)
            read.assert_called_once()

    def test_hidden_or_cropped_badge(self):
        ImageDraw.Draw(self.frame).rectangle((328,117,399,138),fill=(20,20,20))
        self.assertFalse(proof.eligible(self.frame,self.box,self.bounds,self.receipt))
        self.assertIsNone(self.read())

    def test_explicit_reference_preserves_extra_printed_digits(self):
        def read(direct):
            return proof.adjudicate(self.frame,self.box,self.bounds,self.receipt,self.roles,
                                    clip=self.clip,reference=direct)
        self.assertEqual(read('160.25')[0],'160.25')
        self.assertIsNone(read('160.65'))

    def test_uncleared_direct_label(self):
        m = dict(text='161',x=344,y=128)
        self.receipt['direct_marks'] = [m]
        self.receipt['pointer_evidence'] = [m | dict(reason='at_reference_tag')]
        self.assertIsNone(self.read())

    def test_change_during_second_phase(self):
        verified = self.read()
        template = proof.glyph_template(self.frame,self.box,self.bounds,self.receipt,verified[0])
        later = deepcopy(self.receipt)
        later['tag_refinement'] = dict(status='unconfirmed')
        recheck = lambda: proof.recheck_template(self.frame,self.box,self.bounds,later,template)
        self.assertEqual(recheck()[0],'160')
        # A painted digit changed under an unchanged transcription.
        geometry = proof._geometry(self.frame,self.box,self.bounds,later)
        _,_,rect,ink = geometry
        x,y = rect[0]+ink[0]+2,rect[1]+ink[1]+2
        r,g,b = self.frame.getpixel((x,y))
        self.frame.putpixel((x,y),(255-r,255-g,255-b))
        self.assertIsNone(recheck())


if __name__=='__main__':
    unittest.main()
