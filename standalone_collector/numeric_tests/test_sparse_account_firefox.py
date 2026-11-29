"""A lone ETH request must reach its own rendered map through the production lane."""
import asyncio
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import socket
import tempfile
from unittest import IsolatedAsyncioTestCase
from uuid import uuid4
from weakref import WeakValueDictionary

from playwright.async_api import async_playwright

from modern_map_cycle_browser import ReaderPageAPI, SharedAccount
from modern_map_cycle_child import lane, read, write
from session_capture import CaptureSession


class IsolatedSession(CaptureSession):
    """Replace only the private database transport with a synthetic receipt."""
    def __init__(self):
        self.cookie = dict(name='fixture',value='test',domain='.coinglass.com',path='/',
                           secure=True,httpOnly=True,sameSite='Lax',expires=-1)
        super().__init__({'cookies':[self.cookie], 'origins':[]}, None, str(uuid4()), 1)
        self.checkpoints = 0

    def _request(self, operation, **fields):
        assert operation == 'checkpoint' and fields['incident_id'] is None
        assert fields['state']['cookies'] == [self.cookie]
        self.checkpoints += 1
        return {'revision': self.revision + 1}


class SparseAccountTests(IsolatedAsyncioTestCase):
    async def check_eth(self, protected_range_available):
        job = str(uuid4())
        html = Path(__file__).with_name('fixtures').joinpath('coin_range_controls.html').read_text()
        if not protected_range_available:
            html = html.replace('data-value="12h">12H</button>', 'data-value="8h">8H</button>')
        session = IsolatedSession()
        docs = []
        async with async_playwright() as engine:
            browser = await engine.firefox.launch()
            raw = await browser.new_context(storage_state=session.state, timezone_id='UTC', locale='en-US')
            async def source(route):
                if route.request.resource_type == 'document':
                    docs.append(route.request.url)
                    await route.fulfill(content_type='text/html',body=html)
                else:
                    await route.abort()
            await raw.route('**/*', source)
            cache = WeakValueDictionary()
            context = ReaderPageAPI(raw,cache)
            cache[raw] = context
            a,b = socket.socketpair()
            client,out = await asyncio.open_connection(sock=a)
            reader,writer = await asyncio.open_connection(sock=b)
            with tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root/job).mkdir()
                account = SharedAccount(context,session)
                log = io.StringIO()
                with redirect_stdout(log):
                    task = asyncio.create_task(lane(reader,writer,context,account,root,index=1))
                    try:
                        async with asyncio.timeout(35):
                            await write(out,[job,'ETH',1,'24H','trace_source'])
                            op,state = await read(client)
                            while op == 'save':
                                # This fixture ends after selection. It has no valid financial result.
                                self.assertEqual(state,'P')
                                await write(out,'committed')
                                op,state = await read(client)
                            self.assertEqual(op,'done')
                    finally:
                        await write(out,None)
                        out.close()
                        if not task.done():
                            task.cancel()
                        await asyncio.gather(task,return_exceptions=True)
                self.assertEqual(docs,['https://www.coinglass.com/LiquidationHeatMap/ETH?mode=coin'])
                selections = [json.loads(line.split(' ',1)[1]) for line in log.getvalue().splitlines()
                              if line.startswith('COINGLASS_CYCLE_RANGE ')]
                if protected_range_available:
                    self.assertEqual(session.checkpoints,1)
                    self.assertEqual([(x['job_id'],x['label']) for x in selections],[(job,'24 hour')])
                else:
                    self.assertEqual(session.checkpoints,0)
                    self.assertEqual(state,'auth_protected_proof_required')
                    self.assertEqual(selections,[])
            await browser.close()

    async def test_eth_only_opens_its_own_24h_range(self):
        await self.check_eth(True)

    async def test_public_chart_without_protected_proof_never_authorizes_read(self):
        await self.check_eth(False)
