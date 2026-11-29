"""Eligibility and one-request binding, including a real local Firefox labelled-column read."""
from unittest import TestCase
from unittest.mock import patch
from types import SimpleNamespace
from PIL import Image
from playwright.sync_api import sync_playwright

import modern_map_axis_motion as motion
from test_cursor_columns import HTML

BOX=(20,40,640,380)
BOUNDS=(31,58,610,375)
SAMPLE=dict(latest_x=610,pointer_y=216,latest_time='2026-11-27T21:30:00Z',period_seconds=1800)


class DispatchTests(TestCase):
    def setUp(self):
        self.image=Image.new('RGB',(180,100),'black')
        self.addCleanup(self.image.close)
        self.off={'off':{'image':self.image}}

    def test_crop_rejects_any_intersecting_private_surface(self):
        chart=(0,0,180,100); bounds=(5,5,125,94)
        self.assertEqual(motion._visual_crop(self.image,chart,bounds,{'unknown':[],'covered':[]}), (5,5,175,90))
        for field in ['unknown','covered']:
            surface={'unknown':[],'covered':[],field:[(8,7,30,15)]}
            with self.assertRaisesRegex(motion.UnverifiedMotion,'crop_obstructed'):
                motion._visual_crop(self.image,chart,bounds,surface)

    def test_provider_reply_after_column_changed_never_reaches_validation(self):
        log=[];spent=set()
        def advisor(e):
            log.append(e['question'])
            return {'status':'assigned','roles':{'fixed_tag':'100'}}
        def check():
            log.append('column')
            if len(log)>3:raise motion.StageFailure('source_not_readable','column_changed')
        with self.assertRaises(motion.StageFailure):
            motion._dispatch_question('opening',{},advisor,self.off,'trace_line',SAMPLE,lambda:log.append('epoch'),check,spent)
        with self.assertRaisesRegex(motion.UnverifiedMotion,'already_reserved'):
            motion._dispatch_question('closing',{},advisor,self.off,'read_tag',SAMPLE,lambda:None,lambda:None,spent)
        self.assertEqual(log,['epoch','column','trace_line','epoch','column'])

    def test_native_clock_leaves_time_to_finish_before_any_charge(self):
        spent=set()
        def too_late(_):
            self.fail('sent under an expired native job budget')
        with self.assertRaisesRegex(motion.UnverifiedMotion,'vision_job_time_insufficient'):
            motion._dispatch_question('opening',{},too_late,self.off,'trace_line',SAMPLE,lambda:None,lambda:None,spent,
                                      remaining_job=lambda:.15,local_seconds=5)
        self.assertFalse(spent)

    def test_unknown_stage_or_empty_crop_never_reserves_request(self):
        with self.assertRaisesRegex(motion.UnverifiedMotion,'invalid_evidence'):
            motion._dispatch_question('other',{},lambda x:self.fail('sent'),self.off,'read_tag',SAMPLE,
                                     lambda:None,lambda:None,set())

    def test_unfamiliar_optical_condition_preserves_local_evidence_only_when_sufficient(self):
        receipt=dict(condition='unfamiliar_visual_appearance')
        options=dict(verify_epoch=lambda:None,verify_vision_column=lambda:None,
                     vision_spend=set(),source_surface={'unknown':[],'covered':[]})
        page=SimpleNamespace(price_role_advisor=lambda _:self.fail('charged on locally verified chart'))
        with patch('modern_map_visual_proof.eligible',return_value=True),patch(
                'modern_map_visual_proof.local_proof',return_value=('153.75',lambda p:p)):
            result=motion.resolve(page,self.image,(0,0,180,100),(5,5,125,94),[],None,SAMPLE,{},receipt,None,
                        'opening',lambda:None,lambda *event:None,**options)
        self.assertEqual(result[0],'153.75')
        self.assertFalse(options['vision_spend'])

    def test_proven_unavailable_precision_never_calls_provider(self):
        receipt=dict(condition='unfamiliar_visual_appearance')
        def no_precision(*a,**kw):
            kw['audit'].update(precision_unavailable=True,condition='visual_price_precision_affects_rows')
        with patch('modern_map_visual_proof.eligible',return_value=True),patch(
                 'modern_map_visual_proof.local_proof',side_effect=no_precision):
            self.assertIsNone(motion.resolve(SimpleNamespace(price_role_advisor=lambda _:self.fail('charged')),
                self.image,(0,0,180,100),(5,5,125,94),[],None,SAMPLE,{},receipt,None,'opening',lambda:None,
                lambda *event:None,verify_epoch=lambda:None,verify_vision_column=lambda:None,vision_spend=set(),
                source_surface={'unknown':[],'covered':[]}))
        self.assertEqual(receipt['condition'],'visual_source_precision_unavailable')


class CurrentColumnTests(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.playwright=sync_playwright().start()
        try:cls.browser=cls.playwright.firefox.launch()
        except BaseException:
            cls.playwright.stop()
            raise
    @classmethod
    def tearDownClass(cls):
        cls.browser.close()
        cls.playwright.stop()
    def setUp(self):
        self.page=self.browser.new_page(viewport={'width':800,'height':500},timezone_id='UTC')
        self.addCleanup(self.page.close)
        self.page.route('**/*',lambda r:r.abort())
        self.page.set_content(HTML)
        self.page.evaluate("""()=>{cfg={prior:'11/27 19:30',latest:'11/27 21:30',relative:'2 h before the latest',
           layer:'dom',period:'30 min'};document.getElementById('tip').style.left='125px';draw()}""")
    def read(self):
        return motion._explicit_column_value(self.page,BOX,BOUNDS,SAMPLE,lambda:None,{})
    def test_reads_only_explicit_reference_inside_the_proven_latest_column(self):
        self.page.evaluate("""()=>{document.body.insertAdjacentHTML('beforeend','<dl><dt>Last price</dt><dd>9999</dd></dl>');
             tip.insertAdjacentHTML('beforeend','<dl><dt>Reference price</dt><dd>1,623.60</dd></dl>')}""")
        self.assertEqual(self.read(),'1,623.60')
        self.assertTrue(self.page.locator('#tip').is_hidden())
        self.page.evaluate("()=>tip.querySelector('dt').textContent='Liquidation level'")
        self.assertIsNone(self.read())
    def test_valid_price_in_neighboring_epoch_is_rejected(self):
        self.page.evaluate("""()=>{cfg.latest='11/27 22:00';
            tip.insertAdjacentHTML('beforeend','<dl><dt>Last price</dt><dd>77</dd></dl>');draw()}""")
        with self.assertRaises(motion.UnverifiedMotion):
            self.read()
        self.assertTrue(self.page.locator('#tip').is_hidden())
