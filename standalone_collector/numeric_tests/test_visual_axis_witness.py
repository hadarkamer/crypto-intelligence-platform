"""An uncalibrated read can be reconstructed only with matching independent source observations."""
import unittest
from unittest.mock import patch
from PIL import Image, ImageDraw

import modern_map_visual_axis as axis
from modern_map_axis_ocr import PrintedWord
from modern_map_visual_proof import certify_axis, eligible


class VisualAxisWitness(unittest.TestCase):
    def setUp(self):
        self.bounds=(10,20,325,239)
        self.box=(10,20,395,220)
        self.clip=(25,20,380,220)
        self.frame=Image.new('RGB',(410,270),(20,20,20))
        draw=ImageDraw.Draw(self.frame)
        palette=[(20,12,60),(50,91,80),(15,100,120),(68,3,85)]
        for x in range(10,325):
            base=palette[(x-10)//70 % len(palette)]
            draw.line((x,20,x,239),fill=base)
            if (x-10)%8<4:
                self.frame.putpixel((x,128),tuple(round(.4*v+.6*190) for v in base))
        draw.rounded_rectangle((329,118,398,137),radius=2,fill=(241,241,241))
        draw.text((335,121),'160',fill=(14,13,12))
        self.words=[]
        self.marks=[]
        for price in (260,220,160,120,80,60):
            y=288-price
            if price!=160:
                draw.text((335,y-6),str(price),fill=(240,240,240))
            word=PrintedWord(str(price),335,y-4,18,8,99)
            self.words.append(word)
            self.marks.append(dict(kind='reference_tag' if price==160 else 'axis_tick',text=str(price),
                x=round(1000*(344-25)/379),y=round(1000*(y-20)/219),frame='off'))
        self.receipt={'plot_rect':list(self.bounds)}
        self.audit={}

    def read(self,marks=None):
        with patch.object(axis,'_native_words',return_value=(self.words,'')):
            return certify_axis(self.frame,self.box,self.bounds,self.receipt,
                {'status':'assigned','marks':self.marks if marks is None else marks},clip=self.clip,audit=self.audit)

    def test_incomplete_local_receipt_uses_native_word_centres(self):
        self.assertFalse(eligible(self.frame,self.box,self.bounds,self.receipt))
        result=self.read()
        self.assertEqual('160',result[0])
        self.assertEqual(128,result[1](160))

    def test_plausible_but_wrong_price_or_position(self):
        for override in ({'text':'161'}, {'x':0}, {'y':0}, {'text':'160.0'}, {'frame':'last'}):
            with self.subTest(override=override):
                self.assertIsNone(self.read([m|override if m['kind']=='reference_tag' else m for m in self.marks]))

    def test_mislabeled_missing_disagreeing_and_duplicated_anchors(self):
        self.assertIsNone(self.read(self.marks[:-2]))
        self.assertIsNone(self.read([self.marks[0],*self.marks[:-1]]))
        self.assertIsNone(self.read([self.marks[0]|{'text':'4'},*self.marks[1:]]))
        self.words.append(PrintedWord('199',335,145,18,8,99))
        self.assertIsNone(self.read())
        self.assertEqual('visual_axis_other_source_marks_conflict',self.audit['condition'])

    def test_supposed_occlusion_must_touch_a_real_badge(self):
        word=PrintedWord('199',335,145,18,8,99)
        self.words.append(word)
        fake=dict(kind='covered_tick',text=None,x=self.marks[0]['x'],y=round(1000*(149-20)/219),frame='off')
        self.assertIsNone(self.read(self.marks+[fake]))
        self.assertEqual('visual_axis_occlusion_not_visible',self.audit['condition'])

    def test_paid_answer_cannot_pass_with_a_missing_line(self):
        self.frame.paste(self.frame.crop((10,127,325,128)),(10,128))
        self.assertIsNone(self.read())
        self.assertEqual('visual_stroke_unconfirmed',self.audit['condition'])
