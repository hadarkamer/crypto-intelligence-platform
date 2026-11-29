"""Drive already-authorized worksheet cycles without a tab at Decision Hub."""
import asyncio
import hashlib
import hmac
import os
import time

from aiohttp import ClientError, ClientSession, ClientTimeout

URL = 'https://trade-plan-pad.lovable.app/api/coinglass-cycle-tick'


async def run():
    key = os.getenv('COINGLASS_COLLECTOR_TOKEN', '')
    if len(key) < 32:
        print('COINGLASS_CYCLE_DRIVER signing unavailable', flush=True)
        return
    last_state = None
    async with ClientSession(timeout=ClientTimeout(total=26)) as session:
        while True:
            ts = str(int(time.time()))
            mac = hmac.new(key.encode(), ('coinglass-cycle-tick-v1\n' + ts).encode(), hashlib.sha256).hexdigest()
            delay = 40
            try:
                async with session.post(URL, headers={'X-DH-Time': ts, 'X-DH-Signature': mac}) as response:
                    if response.status != 200:
                        raise ValueError('http_' + str(response.status))
                    data = await response.json()
                    if not isinstance(data, dict) or type(data.get('active')) is not bool:
                        raise ValueError('invalid_reply')
                    delay = 3 if data['active'] else 20
                    state = 'active' if data['active'] else 'idle'
                    if state != last_state:
                        print('COINGLASS_CYCLE_DRIVER ' + state, flush=True)
                        last_state = state
            except (ClientError, TimeoutError, ValueError) as error:
                reason = str(error) if isinstance(error, ValueError) else type(error).__name__
                if reason != last_state:
                    print('COINGLASS_CYCLE_DRIVER ' + reason[:80], flush=True)
                    last_state = reason
            await asyncio.sleep(delay)
