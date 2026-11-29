"""A real Firefox source field with a new column order, bound to the native intervention."""
from unittest import TestCase
from playwright.sync_api import sync_playwright

from model1_execution import StageFailure
from modern_map_basic_numbers import fact_rows
from modern_map_overview import overview
from modern_map_visual_fields import field_frame, read_field_marks, field_capture
from modern_map_visual_intervention import intervene

SOURCE = """<style>
[data-lv]{display:flex;gap:2em;width:290px;height:34px;align-items:center}
</style>
<div id="row" data-lv><span data-field="amount">8.3M</span><span data-field="price">105</span>
<span data-field="distance">+5.00%</span></div>
<div data-lv><span>90</span><span>8.3M</span><span>-10.00%</span></div>
<div>private text outside the market row</div>"""


class VisibleLevelTests(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.engine=sync_playwright().start()
        cls.browser=cls.engine.firefox.launch()
    @classmethod
    def tearDownClass(cls):
        cls.browser.close()
        cls.engine.stop()
    def setUp(self):
        self.page=self.browser.new_page(viewport={'width':720,'height':450})
        self.addCleanup(self.page.close)
        self.page.route('**/*',lambda route:route.abort())
        self.page.set_content(SOURCE)
        self.spend=set()
        self.audit=[]

    def read(self, *, phase='opening', mode='assigned'):
        page=self.page
        facts=overview(page)
        self.assertEqual(1,facts['unreadable_sidebar_containers'])
        _,native=field_capture(page,facts)
        calls=[]
        def advise(payload):
            calls.append(payload)
            self.assertEqual(payload['question'],'read_levels')
            self.assertEqual(payload['stage'],phase)
            self.assertIsNone(payload['column'])
            self.assertEqual([f['state'] for f in payload['frames']],['off'])
            x,y,w,h=native['rect']
            # A fake provider nominates text printed at these source pixels.
            marks=[dict(frame='off',kind=word['kind'],text=word['text'],
                        x=round(((word['left']+word['right'])/2-x)*1000/(w-1)),
                        y=round(((word['top']+word['bottom'])/2-y)*1000/(max(33,h)-1)))
                   for word in native['words']]
            if mode=='rounded_replacement':marks[0]['text']='8.4M'
            if mode=='swapped':marks[0]['kind'],marks[1]['kind']=marks[1]['kind'],marks[0]['kind']
            if mode=='late':
                page.locator('#row [data-field=amount]').evaluate("el=>el.textContent='9.3M'")
            return {'status':'assigned','roles':{'status':'assigned','marks':marks}}
        page.price_role_advisor=advise
        def verify(roles,ctx,audit):return read_field_marks(page,roles,ctx,audit,fact_rows)
        out=intervene(page,phase,'read_levels','source_market_levels','level_list_shape',
            frame_source=lambda:field_frame(page,facts,lambda:None),stamp=None,column=None,
            guard=lambda:None,check_column=None,spend=self.spend,verify=verify,
            emit=lambda _,r:self.audit.append(r))
        self.assertEqual(1,len(calls))
        return out

    def test_public_field_recovers_unfamiliar_order_before_axis_or_clock(self):
        rows=fact_rows(self.read())
        self.assertCountEqual([(r['raw_price'],r['raw_value'],r['raw_distance_pct']) for r in rows],
                              [('105','8.3M','+5.00%'),('90','8.3M','-10.00%')])
        self.assertEqual('ok',self.audit[-1]['status'])
        with self.assertRaises(StageFailure) as failure:self.read(phase='closing')
        self.assertEqual('vision_job_already_reserved',failure.exception.basic_reason)

    def test_wrong_semantics_stale_or_inaccurate_reading_cannot_override_source(self):
        for mode in ('swapped','rounded_replacement','late'):
            with self.subTest(mode=mode):
                self.page.set_content(SOURCE)
                self.spend.clear()
                with self.assertRaises(StageFailure) as failure:self.read(mode=mode)
                self.assertEqual('vision_source_unconfirmed',failure.exception.basic_reason)
                self.assertEqual('failed',self.audit[-1]['status'])

    def test_unrelated_content_excluded_before_callback(self):
        self.page.locator('#row').evaluate("r=>r.append(' personal data')")
        self.assertIsNone(field_capture(self.page,overview(self.page))[1])
        self.page.set_content(SOURCE)
        self.page.locator('#row').evaluate("r=>r.insertAdjacentHTML('beforeend','<input>')")
        self.assertIsNone(field_capture(self.page,overview(self.page))[1])
