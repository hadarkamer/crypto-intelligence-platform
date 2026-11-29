"""A reference line can coincide with a heat band's edge throughout a native row."""
from unittest import TestCase
from unittest.mock import patch

from PIL import Image, ImageDraw
import modern_map_axis as axis


class BandEdgeLineTests(TestCase):
    width = 338
    y = 100
    base_colors = ((20, 10, 50), (40, 80, 90), (70, 35, 80), (65, 110, 20))
    tint = (184, 192, 204)

    def paint(self, *, width=3, phase=2, kind='line', shift=0):
        self.image = Image.new('RGB', (400, 201), (18, 21, 27))
        self.addCleanup(self.image.close)
        self.draw = ImageDraw.Draw(self.image)
        self.draw.rectangle((341, 91, 390, 109), fill=(240, 240, 240))
        y = self.y + shift
        for x in range(self.width + 2):
            band = min(3, x * 4 // self.width)
            base = self.base_colors[band]
            ink = tuple(round(.4*a+.6*b) for a, b in zip(base, self.tint))
            # The lower neighbor has the stroke's exact green but a different
            # palette. Green-channel contrast to both sides cannot see the line.
            other = (ink[0] - 40, ink[1], ink[2] - 45)
            self.draw.line((x, y - 5, x, y), fill=base)
            self.draw.line((x, y + 1, x, y + 5), fill=other)
            start = phase + (1 if kind == 'phase' and band == 3 else 0)
            if (x - start) % (2 * width) < width:
                if kind == 'torn' and x >= self.width - 12:
                    continue
                if kind == 'opaque':
                    ink = (145, ink[1], 111)
                if kind == 'constant':
                    ink = self.tint
                if kind == 'erased':
                    continue
                self.draw.point((x, y), fill=ink)

    def read(self, price='50', ticks=None, explicit=None):
        marks = ticks if ticks is not None else [(str(p), 360, 200 - 2*p) for p in (5, 20, 40, 60, 80, 95)]
        if price is not None:
            marks = [*marks, (price, 360, self.y)]
        report = {}
        value = axis.axis_scale(self.image, (0, 0, *self.image.size), (0, 0, self.width, 200),
                                marks, audit=report, reference=explicit)
        return value, report

    def test_scaled_footprints_and_phases_share_one_tint(self):
        for width, phase in ((2, 1), (3, 4), (5, 7)):
            with self.subTest(width=width):
                self.paint(width=width, phase=phase)
                price, report = self.read()
                self.assertEqual((price[0], report.get('band_edge_line_row')), ('50', self.y))

    def test_dots_absence_wrong_row_and_detached_tail_are_rejected(self):
        variants = (dict(width=1), dict(kind='erased'), dict(shift=2),
                    dict(kind='torn'), dict(kind='phase'), dict(kind='opaque'))
        for variant in variants:
            with self.subTest(variant=variant):
                self.paint(**variant)
                self.assertIsNone(self.read()[0])

    def test_invalid_axis_badge_or_conflicting_reference_is_still_rejected(self):
        self.paint()
        self.assertIsNone(self.read('27')[0])
        self.assertIsNone(self.read(None)[0])
        self.assertIsNone(self.read(None, explicit='50')[0])
        self.assertIsNone(self.read('50', explicit='51')[0])
        self.assertIsNone(self.read('50', ticks=[('1', 360, 195), ('4', 360, 192)])[0])

    def test_uniform_grid_texture_does_not_prove_a_translucent_stroke(self):
        self.paint(kind='constant')
        self.assertFalse(axis._band_edge_dashes(self.image, 0, self.width-2, self.y))

    def test_existing_confirmed_dashes_skip_band_edge_work(self):
        self.paint(kind='erased')
        for x in range(0, self.width, 8):
            self.draw.line((x, self.y, x+3, self.y), fill=(255, 255, 255))
        with patch.object(axis, '_band_edge_dashes', side_effect=AssertionError('unnecessary work')):
            self.assertEqual(self.read()[0][0], '50')
