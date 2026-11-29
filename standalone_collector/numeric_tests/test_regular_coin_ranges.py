"""Use the shipped reader and Firefox to select each range from the regular Coin controls."""
from pathlib import Path
from unittest import TestCase

from playwright.sync_api import sync_playwright
from model1_execution import StageFailure
from modern_map_reader import choice, map_access_budget, map_url, open_verified_map, symbol_control


class RegularCoinRangeTests(TestCase):
    def test_visible_range_coin_identity_and_repaint_in_one_document(self):
        html = (Path(__file__).parent / 'fixtures' / 'coin_range_controls.html').read_text()
        entry = map_url('BTC', 1)
        with sync_playwright() as engine:
            browser = engine.firefox.launch(headless=True)
            page = browser.new_page()
            requests = []
            def local_source(route):
                requests.append(route.request.url)
                if route.request.url == entry:
                    route.fulfill(content_type='text/html', body=html)
                else:
                    route.abort()
            page.route('**/*', local_source)
            for target, shown in [('12H','12H'), ('24H','24 hour'), ('48H','48 hour')]:
                with self.subTest(target=target), map_access_budget(12):
                    result = open_verified_map(page, 'BTC', 1, target)
                    self.assertEqual(result['range_selection'], {'label':shown,'value':target.lower()})
                    self.assertEqual(page.url, entry)
                    self.assertTrue(choice(page, 'Coin'))
                    self.assertTrue(choice(page, 'Model 1'))
                    self.assertEqual(symbol_control(page, 'BTC').inner_text(), 'BTC')
                    self.assertEqual(page.locator('canvas').get_attribute('data-drawn'), target.lower())
            self.assertEqual(requests.count(entry), 1)
            # Revalidation must not correct the source silently once reading has begun.
            for change, reason in [
                ("document.querySelector('#asset').textContent='ETH'", 'map_symbol_unverified'),
                ("document.querySelector('ul li').className=''; document.querySelector('ul li:nth-child(2)').className='selected'", 'map_model_unverified'),
                ("const modes=document.querySelectorAll('ul')[1].children; modes[0].className='selected'; modes[1].className=''", 'map_coin_mode_unverified'),
                ("document.querySelector('#range').textContent='12H'", 'map_range_unverified'),
            ]:
                with self.subTest(reason=reason):
                    page.goto(entry)
                    page.evaluate(change)
                    traces = []
                    with self.assertRaises(StageFailure) as caught, map_access_budget(2):
                        open_verified_map(page, 'BTC', 1, '24H', verify_selected_only=True,
                                          observe=lambda _, event: traces.append(event))
                    self.assertEqual(caught.exception.basic_reason, reason)
                    self.assertEqual(traces[-1]['condition'], reason)
            browser.close()
