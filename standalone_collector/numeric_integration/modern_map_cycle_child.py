"""One secret-isolated Firefox process for a drain of the numerical map queue."""
import asyncio
from contextlib import AsyncExitStack
import json
import os
from pathlib import Path
import socket
import sys
import time
from uuid import UUID
from weakref import WeakValueDictionary

from model1_execution import AD_HOSTS, StageFailure
from modern_map_cycle_browser import ReaderPageAPI, SharedAccount, pointer_timing, run_reader, wait
from modern_map_task import _process_basic_btc, check_ocr_runtime

MAP_TIMEOUT = 300


async def write(stream, message):
    stream.write(json.dumps(message, separators=(',', ':')).encode() + b'\n')
    await stream.drain()


async def read(stream):
    line = await stream.readline()
    if not line:
        raise EOFError()
    return json.loads(line)


async def lane(reader, writer, context, account, directory, index=0, page=None, initial_open_ms=None):
    """A tab is reused only after its own job is closed and independently acknowledged."""
    from dedicated_map_flow import MapTarget
    from modern_map_basic_numbers import basic_target, coin_map_url
    page_number = int(page is not None)
    try:
        while msg := await read(reader):
            trace_source = len(msg) == 5 and msg[-1] == 'trace_source'
            job, symbol, model, timeframe = msg[:4] if trace_source else msg
            if str(UUID(job)) != job or not basic_target(symbol, model, timeframe):
                raise ValueError('invalid_cycle_map')
            root = directory / job
            reading = False
            failure_stage = None
            same_document_after_failure = False
            def source_event(event, **details):
                if not trace_source:
                    return
                print('COINGLASS_CYCLE_SOURCE '+json.dumps(dict(
                    job_id=job, symbol=symbol, model=model, timeframe=timeframe, tab_index=index,
                    browser_child_pid=os.getpid(), page_number=page_number, event=event,
                    monotonic_ns=time.monotonic_ns(), unix_ns=time.time_ns(), **details),separators=(',',':')),flush=True)
            async def save(action):
                await write(writer, ['save', action.decode('ascii')])
                if (await read(reader)) != 'committed':
                    raise StageFailure('evidence_store_failed')
            vision_requested = False
            def ask_price_roles(evidence):
                nonlocal vision_requested
                if vision_requested:
                    return {'status':'already_reserved_or_budget_exhausted'}
                vision_requested=True
                from modern_map_vision import ask_parent
                return wait(ask_parent(reader,writer,evidence))
            def capture(s, m, t, image, *, observe, base_only):
                assert base_only
                page.price_role_advisor=ask_price_roles
                page.visual_job_seconds_left=lambda:max(0,job_timeout.when()-loop_clock())
                def market_event(kind, data):
                    nonlocal reading, failure_stage, same_document_after_failure
                    if kind == 'preparation_timing':
                        source_event('preparation_stage', stage=data['name'], elapsed_ms=data['elapsed_ms'])
                        return
                    if kind == 'observation_restart':
                        failure_stage = None
                        same_document_after_failure = False
                        source_event('source_reobservation')
                    if kind == 'stage' and data.get('status') == 'failed':
                        failure_stage = data.get('name')
                        same_document_after_failure = False
                    if kind == 'stage' and data.get('name') == 'post_failure_market_observation':
                        # Emitted only after checking the original document and reading its market clock.
                        same_document_after_failure = data.get('status') == 'observed'
                    if kind == 'range_selection':
                        from modern_map_basic_numbers import range_matches
                        import re
                        label,value = data.get('label'),data.get('value')
                        if range_matches(t,label) and (value is None or re.fullmatch('[a-zA-Z0-9 ._-]{1,32}',value)):
                            print('COINGLASS_CYCLE_RANGE '+json.dumps(dict(job_id=job,label=label,value=value)),flush=True)
                    else:
                        if kind == 'stage' and not reading and data.get('name') in (
                            'map_access', 'map_navigation', 'basic_identity_start', 'chart_readiness',
                            'wait_for_stable_chart', 'capture_chart_and_controls', 'source_layout',
                        ):
                            source_event('preparation_stage', stage=data['name'], elapsed_ms=data.get('elapsed_ms'))
                        if kind == 'stage' and data.get('status') == 'ok':
                            name = data.get('name')
                            if name == 'basic_identity_start':
                                reading = True
                                source_event('read_start')
                            elif name == 'read_market_overview' and reading:
                                source_event('overview_read')
                            elif name == 'basic_end_observation' and reading:
                                source_event('read_end')
                                reading = False
                        observe(kind, data)
                return wait(account.read(page, MapTarget(s,m,t), image, market_event))
            error = None
            retire = False
            waits = []
            timing = pointer_timing.set(waits.append if trace_source else None)
            try:
                loop_clock=asyncio.get_running_loop().time
                async with asyncio.timeout(MAP_TIMEOUT) as job_timeout:
                    account.allowed()
                    if not context.raw.browser.is_connected():
                        raise StageFailure('source_capture_failed')
                    if initial_open_ms is not None:
                        source_event('page_open', elapsed_ms=initial_open_ms)
                        initial_open_ms = None
                    if page is None:
                        opening = time.monotonic_ns()
                        page = context.wrap(await context.raw.new_page())
                        page_number += 1
                        source_event('page_open', elapsed_ms=(time.monotonic_ns()-opening)/1e6)
                    await run_reader(_process_basic_btc, root, job, lambda action: wait(save(action)),
                        base_only=True, target=(symbol, model, timeframe), capture_fn=capture)
            except Exception as failure:
                if reading:
                    source_event('read_error')
                error = ('source_timeout' if isinstance(failure, TimeoutError) else
                         getattr(failure, 'code', 'source_capture_failed'))
                if trace_source:
                    try:
                        from model1_execution import CODES
                        from modern_map_reader import _route_observed
                        first = getattr(failure, 'first_failure_code', error)
                        secondary = getattr(failure, 'secondary_guard_code', None)
                        details = dict(job_id=job, symbol=symbol, model=model, timeframe=timeframe, tab_index=index,
                            page_number=page_number, phase='before_tab_cleanup', first_code=first if first in CODES else 'source_capture_failed',
                            terminal_code=error if error in CODES else 'source_capture_failed',
                            expected_url=coin_map_url(symbol, model), observed_url=_route_observed(page.raw.url) if page is not None else None)
                        import re
                        if isinstance(failure_stage, str) and re.fullmatch(r'[a-z][a-z0-9_]{0,64}', failure_stage):
                            details['last_failed_stage'] = failure_stage
                        if secondary in CODES:
                            details['secondary_guard_code'] = secondary
                        print('COINGLASS_CYCLE_FAILURE '+json.dumps(details,separators=(',',':')),flush=True)
                    except Exception:
                        pass  # Supplemental diagnostics must not mask the original failure or block tab cleanup.
                # Partial receipt handling has finished. Keep a responsive source tab for
                # the next job, whose selection and opening identity are independently proved.
                keep_page = (
                    isinstance(failure, StageFailure) and error == 'source_not_readable'
                    and failure_stage in ('basic_verified_price_axis', 'basic_verify_closing_market')
                    and same_document_after_failure
                    and not getattr(failure, 'secondary_guard_code', None)
                    and not getattr(failure, 'first_failure_code', None)
                    and page is not None and context.raw.browser.is_connected()
                    and not page.raw.is_closed() and page.raw.url == coin_map_url(symbol, model)
                )
                if page is not None and not keep_page:
                    try:
                        async with asyncio.timeout(4):
                            await page.raw.close()
                    except Exception:
                        if context.raw.browser.is_connected() and not page.raw.is_closed():
                            # A tab which cannot close is never returned to the pool.
                            retire = True
                    page = None
                if not context.raw.browser.is_connected():
                    retire = True
            finally:
                pointer_timing.reset(timing)
                source_event('pointer_timing', wait_ms=round(sum(waits)/1e6,3), acquisitions=len(waits))
            await write(writer, ['retire' if retire else 'done', error])
            if retire:
                return
    except (ConnectionError, EOFError):
        # Parent cancellation or a retired pipe affects only this slot.
        return
    finally:
        writer.close()
        if page is not None and not page.raw.is_closed():
            try:
                async with asyncio.timeout(4):
                    await page.raw.close()
            except Exception:
                # The context/process owner guarantees final teardown.
                pass


async def serve(folder, fds):
    from playwright.async_api import async_playwright
    from session_capture import CaptureSession
    # Strip ownership/IPC metadata before starting any browser descendants.
    session = CaptureSession.from_environment()
    browser = context = None
    async with AsyncExitStack() as cleanup:
        streams = []
        for fd in fds:
            os.set_inheritable(fd, False)
            reader, writer = await asyncio.open_connection(sock=socket.socket(fileno=fd),limit=4096)
            cleanup.callback(writer.close)
            streams.append((reader, writer))
        try:
            try:
                check_ocr_runtime()
                check = session.source_cooldown()
                if check['code'] != 'allowed':
                    raise StageFailure(check['code'])
            except StageFailure as failure:
                # Deliver the real setup/cooldown reason for each incoming job.
                # No Firefox launch or authentication attempt is required.
                async def reject(reader, writer, code):
                    try:
                        while await read(reader):
                            await write(writer,['done',code])
                    except (ConnectionError,EOFError):
                        pass
                await asyncio.gather(*(reject(r,w,failure.code) for r,w in streams))
                return
            pw = await cleanup.enter_async_context(async_playwright())
            browser = await pw.firefox.launch(headless=True, timeout=20000,
                env={k:os.environ[k] for k in ('HOME','LANG','PATH','LD_LIBRARY_PATH') if k in os.environ})
            cleanup.push_async_callback(browser.close)
            raw = await browser.new_context(storage_state=session.state,locale='en-US',timezone_id='UTC',
                color_scheme='dark',device_scale_factor=1,viewport={'width':1440,'height':1280})
            cleanup.push_async_callback(raw.close)
            await raw.route(AD_HOSTS, lambda route: route.abort())
            cache = WeakValueDictionary()
            context = ReaderPageAPI(raw, cache)
            cache[raw] = context
            account = SharedAccount(context, session)
            async def open_page():
                started = time.monotonic_ns()
                page = context.wrap(await raw.new_page())
                return page, (time.monotonic_ns()-started)/1e6

            pages = (await asyncio.gather(*(open_page() for _ in streams))
                     if len(streams) == 3 else [(None, None)] * len(streams))
            async with asyncio.TaskGroup() as group:
                for index, ((reader, writer), (page, open_ms)) in enumerate(zip(streams, pages)):
                    group.create_task(lane(reader,writer,context,account,folder,index,page,open_ms))
        finally:
            await run_reader(session.finish,context)


if __name__ == '__main__':
    asyncio.run(serve(Path(sys.argv[1]), [int(v) for v in sys.argv[2:]]))
