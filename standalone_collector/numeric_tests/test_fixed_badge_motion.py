"""A retained native draw must move. Nomination cannot substitute for source pixels."""
from unittest import TestCase
from PIL import Image,ImageDraw
from modern_map_axis_motion import _fixed_print,_painted_cursor,UnverifiedMotion
from modern_map_axis_ocr import PrintedWord


class FixedBadgeMotion(TestCase):
    def setUp(self):
        self.frames={}
        fixed=PrintedWord('10.25',9,48,22,7,96)
        for name,y in [('y1',20),('y2',78),('off',-5)]:
            im=Image.new('RGB',(80,100),'#303844')
            self.addCleanup(im.close)
            draw=ImageDraw.Draw(im)
            draw.rectangle((7,40,52,63),fill='#f0f0f0')
            draw.text((9,43),'10.25',fill='#0f0f0f')
            frame=dict(image=im,words=[fixed],point=(5,y),marks=[])
            if name!='off':
                value='12.22' if name=='y1' else '9.44'
                draw.rectangle((7,y-8,52,y+8),fill='#21262f')
                draw.text((9,y-8),value,fill='#f2f4fe')
                word=PrintedWord(value,9,y-6,24,11,98)
                frame['words'].append(word)
                frame['marks'].append(dict(text=value,x=9,y=y+.25))
            self.frames[name]=frame
        self.clip=(0,0,80,100)
        self.band=(40,63)

    def test_cursor_source_and_pixels_corroborate_an_ambiguous_digit(self):
        first=self.frames['y1']
        first['words'][-1]=first['words'][-1]._replace(text='72.22')
        def read(value):
            return _painted_cursor(self.frames,'y1','y2',self.clip,5,value)[0].text
        for val in [None,'72.22','12.23']:
            with self.subTest(val=val), self.assertRaises(UnverifiedMotion):
                read(val)
        self.assertEqual(read('12.22'),'12.22')
        self.frames['off']['marks']=first['marks'].copy()
        with self.assertRaises(UnverifiedMotion):
            read('12.22')

    def test_draw_event_without_motion_cannot_identify_a_cursor(self):
        self.frames['off']['image'].paste(self.frames['y1']['image'],(0,0))
        with self.assertRaises(UnverifiedMotion):
            _painted_cursor(self.frames,'y1','y2',self.clip,5,'12.22')

    def test_badge_interior_must_preserve_the_print(self):
        self.assertEqual(_fixed_print(self.frames,self.clip,5,self.band),'10.25')
        for state in ('y1','y2'):
            ImageDraw.Draw(self.frames[state]['image']).rectangle((20,51,24,54),fill='black')
        with self.assertRaises(UnverifiedMotion):
            _fixed_print(self.frames,self.clip,5,self.band)
