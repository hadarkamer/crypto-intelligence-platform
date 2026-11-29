"""Exercise the real supervisor/owner boundary with a synthetic credential and no external network."""
import asyncio
import os
from pathlib import Path
import sys
import tempfile
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch

HERE = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(HERE))
import scoped_worker
import modern_map_cycle
from modern_map_vision import server_read


class SignerHandoff(IsolatedAsyncioTestCase):
    async def test_status_and_browser_have_no_signer_but_run_process_can_sign(self):
        marker = 'isolated-test-callback-credential-123456789'
        recorded = []
        async def supervisor_spawn(*args, **kwargs):
            env = kwargs['env']
            recorded.append((args,env))
            class Process:
                returncode = 0
                async def communicate(self): return b'{}',b''
                async def wait(self): return 0
            return Process()
        with patch.dict(os.environ,{'COINGLASS_COLLECTOR_TOKEN':marker, 'OPENAI_API_KEY':'fixture-only'}), \
                patch.object(asyncio,'create_subprocess_exec',supervisor_spawn):
            await scoped_worker.launch('status',capture=True)
            await scoped_worker.launch('run','fixture-cycle','fixture-dispatch')
        self.assertNotIn('COINGLASS_COLLECTOR_TOKEN',recorded[0][1])
        run_env=recorded[1][1]
        self.assertEqual(run_env['COINGLASS_COLLECTOR_TOKEN'],marker)
        self.assertNotIn('OPENAI_API_KEY',run_env)

        class Owner:
            async def begin(self): pass
            async def open_transport(self,env):
                self.browser_env=env
                raise LookupError('intercepted_browser_environment')
            async def finish(self,transport): pass
        owner=Owner()
        with patch.dict(os.environ,run_env,clear=True):
            with tempfile.TemporaryDirectory() as folder, self.assertRaisesRegex(LookupError,'intercepted_browser_environment'):
                async with modern_map_cycle.browser_child(owner, Path(folder),1):
                    self.fail('test must stop before starting Firefox')
        self.assertNotIn('COINGLASS_COLLECTOR_TOKEN',owner.browser_env)
        self.assertNotIn('OPENAI_API_KEY',owner.browser_env)

    async def test_missing_signer_never_counts_as_a_transmitted_request(self):
        with patch.dict(os.environ,{},clear=True), patch('modern_map_vision.HTTPSConnection') as transport:
            self.assertEqual(server_read({},{}),{'status':'callback_key_missing',
                                                  'delivery_state':'not_dispatched_by_this_request'})
            transport.assert_not_called()
