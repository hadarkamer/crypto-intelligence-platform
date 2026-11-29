"""A corner shadow on a printed axis badge is evidence only when every stroke remains."""
from unittest import TestCase
from PIL import Image, ImageDraw, ImageFont

from modern_map_axis_motion import _stationary_ink


class CornerShadowTests(TestCase):
    @staticmethod
    def sample(label, position, left_side):
        source=Image.new('RGB',(96,32),(241,241,241))
        ImageDraw.Draw(source).text(position,label,fill=(16,16,16),font=ImageFont.load_default(size=17))
        shaded=source.copy()
        for x in range(source.width):
            for y in range(source.height):
                distance=x if left_side else source.width-1-x
                opacity=max(0.,.08-distance*.002+(y-source.height/2)*.0007)
                shaded.putpixel((x,y),tuple(round(v*(1-opacity)) for v in source.getpixel((x,y))))
        return source,shaded

    def test_visible_digits_under_a_corner_shadow(self):
        for label,location,left in [('2.84',(8,4),True),('7,316',(35,8),False)]:
            with self.subTest(label=label):
                source,shadow=self.sample(label,location,left)
                with source,shadow:
                    # A contour at 181 crosses the cut when its anti-aliased ink dims.
                    # Both images otherwise carry the same fixed dots, commas and digits.
                    xx,yy=(15,7) if left else (76,14)
                    source.putpixel((xx,yy),(181,181,181))
                    d=xx if left else source.width-1-xx
                    a=max(0.,.08-d*.002+(yy-source.height/2)*.0007)
                    shadow.putpixel((xx,yy),(round(181*(1-a)),)*3)
                    proof={}
                    self.assertTrue(_stationary_ink(source,shadow,(60,120,180),proof))
                    self.assertEqual(proof.get('stationary_tag_proof'),'neutral_corner_shadow')
                    # A new stroke or a locally painted patch incompatible with the common
                    # neutral fading field cannot be incorporated into a plausible badge.
                    for color in ((16,16,16),(110,110,110),(170,156,166)):
                        with shadow.copy() as changed:
                            changed.putpixel((xx+1,1),color)
                            self.assertFalse(_stationary_ink(source,changed,(60,120,180)))

    def test_shading_without_an_intact_edge_or_with_displaced_digits_is_ambiguous(self):
        source,shadow=self.sample('6.75',(13,7),True)
        with source,shadow:
            source.putpixel((8,5),(181,181,181))
            shadow.putpixel((8,5),(170,170,170))
            with shadow.copy() as darkened:
                for y in range(source.height):darkened.putpixel((source.width-1,y),(225,225,225))
                self.assertFalse(_stationary_ink(source,darkened,(60,120,180)))
            changed=Image.new('RGB',source.size,(241,241,241))
            with changed:
                ImageDraw.Draw(changed).text((14,7),'6.75',fill=(16,16,16),font=ImageFont.load_default(size=17))
                self.assertFalse(_stationary_ink(source,changed,(60,120,180)))
