"""Only omit a tick whose own native lettering is visibly cut by the reference rail."""
import unittest

from PIL import Image, ImageDraw

from modern_map_axis_ocr import PrintedWord, _covered_tick_glyph


class OverpaintedTickTests(unittest.TestCase):
    def _fixture(self, below=False, complete=False, replace=False):
        image=Image.new('RGB',(90,165),(18,21,27))
        draw=ImageDraw.Draw(image)
        def y(v): return 164-v if below else v
        def word_at(row,text,confidence=95):
            top=min(y(row),y(row+10))
            return PrintedWord(text,11,top,24,10,confidence)
        words=[]
        for i,row in enumerate((14,37,93,116)):
            for x in (14,19,20,26,30):
                for off in range(2,10):
                    draw.point((x,y(row+off)),fill=(138,147,160))
            words.append(word_at(row,str(50-i)))
        # The last glyph has a real descender. The opposite control ends
        # above the badge and is completely printed, including its decimal.
        for x in (14,19,20,26,30):
            for off in range(2,5 if complete else 10):
                draw.point((x,y(60+off)),fill=(138,147,160))
        band=sorted((y(67),y(82)))
        draw.rectangle((8,band[0],78,band[1]),fill=(241,241,241))
        suspect=word_at(60,'7.5',confidence=70)
        if replace:
            draw.line((8,y(66),78,y(66)),fill=(18,21,27))
        return image,words+[suspect],suspect,band

    def test_native_strokes_meet_opaque_rail(self):
        for below in (False,True):
            image,words,suspect,band=self._fixture(below=below)
            self.assertTrue(_covered_tick_glyph(suspect,band,image,words))

    def test_adjacent_fully_printed_or_detached_tick_remains(self):
        for opts in ({'complete':True},{'replace':True}):
            image,words,suspect,band=self._fixture(**opts)
            self.assertFalse(_covered_tick_glyph(suspect,band,image,words))
            for text in ('4','0.4'):
                self.assertFalse(_covered_tick_glyph(suspect._replace(text=text),band,image,words))
