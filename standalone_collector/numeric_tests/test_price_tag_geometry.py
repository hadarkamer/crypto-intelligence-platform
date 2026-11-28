"""Printed-price precision and optical evidence at a badge boundary."""
from unittest import TestCase
from PIL import Image, ImageDraw

from modern_map_axis import axis_scale
from modern_map_axis_ocr import PrintedWord, _rim_artifact
from modern_map_checkpoint import _numeric_price_receipt


class PriceTagGeometryTests(TestCase):
    def setUp(self):
        self.image = Image.new('RGB',(201,241),'#12151b')
        self.addCleanup(self.image.close)
        self.draw = ImageDraw.Draw(self.image)
        # On this chart y = 210 - 8*price. The source prints the whole
        # reference as 10, while its signed levels imply an actual 9.60.
        self.draw.rectangle((141,127,197,139),fill='#f1f1f1')
        self.line(133)
        self.ticks = [(str(p),149,210-8*p) for p in (2,4,6,14,18,22,24)]
        self.rows = [dict(raw_price='10.56',raw_distance_pct='+10.00%'),
                     dict(raw_price='8.64',raw_distance_pct='-10.00%')]

    def line(self,y):
        for x in range(0,138,8):
            self.draw.line((x,y,x+3,y),fill='#c0c0c0')

    def read(self,tag,rows,ticks=None):
        receipt={}
        value=axis_scale(self.image,(0,0,*self.image.size),(0,0,140,240),
                         [*(self.ticks if ticks is None else ticks),(tag,148,133)],
                         sidebar_levels=rows,audit=receipt)
        return value,receipt

    def test_printed_reference_must_be_unique_across_the_entire_two_sided_range(self):
        price,proof=self.read('10',self.rows)
        self.assertEqual(price[0],'10')
        self.assertIn({'text':'4','y':178},proof['ticks'])
        self.assertEqual(proof['rounded_reference_proof']['line_rows'],[133])
        receipt=_numeric_price_receipt(dict(proof,status='observed'))
        self.assertEqual(receipt['rounded_reference_proof'],proof['rounded_reference_proof'])
        for tag,rows in [('9',self.rows),('10',self.rows[:1]),('10',None),('10.0',self.rows),
                         ('10',[*self.rows,dict(raw_price='8.20',raw_distance_pct='-10.00%')]),
                         ('10',[dict(raw_price='11',raw_distance_pct='+10%'),
                                dict(raw_price='8',raw_distance_pct='-10%')])]:
            with self.subTest(tag=tag,rows=rows):
                self.assertIsNone(self.read(tag,rows)[0])

    def test_consistent_rail_cannot_replace_dashed_line_or_fix_a_tick(self):
        self.draw.rectangle((0,133,138,133),fill='#12151b')
        self.assertEqual(self.read('10',self.rows)[1]['condition'],'reference_line_missing')
        self.line(131)
        self.assertIsNone(self.read('10',self.rows)[0])  # valid tag centre, wrong line
        self.line(133)
        self.assertIsNone(self.read('10',self.rows)[0])  # competing split lines
        self.assertIsNone(self.read('10',self.rows,[*self.ticks,('8',149,139)])[0])

    def test_fully_printed_short_glyph_is_not_an_occluded_rim(self):
        rect=(143,129,195,138); band=(127,139)
        real=PrintedWord('4',185,123,6,10,98)
        self.assertIsNone(_rim_artifact(self.image,real,band,rect,10))
        # An apparently shallow OCR token outside the badge has no visible
        # overprint. Its value (including a decimal) cannot decide its role.
        for text in ('4','0.4'):
            ghost=PrintedWord(text,147,124.5,22,2.75,0)
            self.assertIsNone(_rim_artifact(self.image,ghost,band,rect,10))
        corner=PrintedWord('4',194,137.5,2.5,2.75,89)
        self.draw.point((196,138),fill='#000000')
        self.assertIsNone(_rim_artifact(self.image,corner,band,rect,10))
