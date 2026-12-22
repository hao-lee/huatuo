# Copyright 2026 The HuaTuo Authors.
# SPDX-License-Identifier: Apache-2.0
"""Compare browser refresh pairs and real uPlot drags with direct RPCs."""

import asyncio
import shutil
from urllib.parse import urlencode

from playwright.async_api import async_playwright

import verify_platform as v
from resources import CLOCK, ROUTES, WALL, expected, monitor, save, server


def link(job):
    params = urlencode({'from': WALL, 'to': WALL+10000, 'var-task_id': job['id']})
    return v.GRAFANA + '/d/huatuo-oncpu-recording?' + params


def kind(request):
    if '/api/ds/query' in request.url and request.method == 'POST':
        return request.post_data_json['queries'][0].get('queryType')
    return None


async def measure(page, job, label, action):
    # The pair latency ends at the later HTTP body, excluding chart painting.
    sent = {}
    def on_request(request):
        if kind(request) in ROUTES:
            sent[request] = CLOCK()

    async def panel(response):
        resp = await response.value
        raw = await resp.body()
        elapsed = 1000*(CLOCK()-start)
        params = resp.request.post_data_json
        target = params['queries'][0]
        assert job['id'] in target['labelSelector'], target
        first, last = int(params['from']), int(params['to'])
        name = target['queryType']
        row = dict(panel=name, ms=elapsed, start=first, end=last, code=resp.status,
                   sent_ms=1000*(sent[resp.request]-start), sent_at=sent[resp.request])
        result = (await resp.json())['results']['A']
        if result.get('error'):
            row['error'] = result['error'][:200]
            return row
        assert resp.ok and raw
        values = result['frames'][0]['data']['values']
        if name == 'metrics':
            weight = sum(values[1])
        else:
            weight = values[1][0]
            assert weight == sum(values[2])
        if 'cpus' in job:
            assert weight == expected(job, first, last), (weight, job, first, last)
        row['weight'] = weight
        return row

    async with page.expect_response(lambda r: kind(r.request)=='metrics') as series, \
               page.expect_response(lambda r: kind(r.request)=='profile') as graph:
        start = CLOCK()
        page.on('request', on_request)
        results = [asyncio.create_task(panel(event)) for event in (series,graph)]
        await action()
    rows = await asyncio.gather(*results)
    page.remove_listener('request', on_request)
    assert rows[0]['start'] == rows[1]['start'] and rows[0]['end'] == rows[1]['end']
    ok = all('weight' in r for r in rows)
    if ok:
        assert rows[0]['weight'] == rows[1]['weight'] > 0, rows
    save('browser', label=label, ok=ok, ms=max(r['ms'] for r in rows), responses=rows)
    return rows


async def drag(page, left, right):
    plot = await page.locator('.u-over').first.bounding_box()
    x, y = plot['x'], plot['y']+plot['height']/2
    await page.mouse.move(x+plot['width']*left, y)
    await page.mouse.down()
    await page.mouse.move(x+plot['width']*right, y, steps=6)
    await page.mouse.up()
    await page.mouse.move(510,39)


async def solo(page, job, url, label):
    rows = await measure(page, job, label+'-open', lambda: page.goto(url))
    assert all('weight' in r for r in rows), rows
    await page.locator('.u-over').first.wait_for()
    for index in range(2):
        await page.wait_for_timeout(550)
        before = rows[0]['end'] - rows[0]['start']
        ratio = .25 if index == 0 else 20/before
        rows = await measure(page, job, label+('-drag' if index == 0 else '-narrow'),
                             lambda: drag(page, .5-ratio, .5+ratio))
        assert all('weight' in r for r in rows), rows
        assert 0 < rows[0]['end']-rows[0]['start'] < before
    print(label, 'narrow ms', rows[0]['end']-rows[0]['start'], 'CPU ns', rows[0]['weight'])


async def rapid(page, job):
    # The next range is selected without waiting for either preceding response.
    events = []
    ranges = {}
    ids = {}

    def record(req, event):
        if kind(req) in ROUTES:
            ids.setdefault(req, len(ids))
            if event == 'start':
                data = req.post_data_json
                ranges[ids[req]] = [int(data['from']), int(data['to'])]
            events.append([ids[req], kind(req), event, round(1000*(CLOCK()-start),1)])

    start = CLOCK()
    page.on('request',lambda req: record(req,'start'))
    page.on('requestfailed',lambda req: record(req,'failed:'+str(req.failure)))
    page.on('response',lambda r: record(r.request,'http:'+str(r.status)))
    page.on('requestfinished',lambda req: record(req,'finished'))
    for i in range(5):
        if not await page.locator('.u-over').count():
            break
        await drag(page, .08+i*.02, .92-i*.02)
        await page.wait_for_timeout(55)
    await page.wait_for_timeout(3500)
    last = {}
    for req, idx in ids.items():
        last[kind(req)] = (req, idx)
    final = {}
    for panel, (req, idx) in last.items():
        resp = await req.response()
        if resp is None or not resp.ok:
            final[panel] = {'code': resp.status if resp else None}
            continue
        result = (await resp.json())['results']['A']
        values = result['frames'][0]['data']['values']
        weight = sum(values[1]) if panel == 'metrics' else values[1][0]
        assert weight == expected(job, *ranges[idx]), (panel, weight, ranges[idx])
        final[panel] = {'code': resp.status, 'range': ranges[idx], 'weight': weight}
    save('rapid', events=events, ranges=ranges, final=final)
    assert len(ids) >= 4 and len(final) == 2
    print('LAST PANELS', final)
    print('RAPID', len(ids), 'requests', len(events), 'events')


async def run(proc, log, jobs, real):
    async with async_playwright() as pw:
        chrome = await pw.chromium.launch(executable_path=shutil.which('google-chrome'),
            args=['--no-sandbox', '--disable-background-timer-throttling', '--disable-renderer-backgrounding'])
        ctx = await chrome.new_context(viewport={'width':1500,'height':1050})
        ctx.set_default_timeout(30000)
        try:
            p = await ctx.new_page()
            with monitor(proc, log, 'real'):
                await solo(p, {'id':real['request_id']}, real['recording_url'], 'real')
            await p.close()
            with monitor(proc,log,'repeated'):
                for _ in range(10):
                    p = await ctx.new_page()
                    await solo(p, jobs['medium0'], link(jobs['medium0']), 'serial')
                    await p.close()
            pages = [await ctx.new_page() for _ in range(4)]
            for n, case in [(1,'same'),(2,'same'),(2,'different'),(4,'same'),(4,'different')]:
                label = f'refresh-{n}-{case}'
                pairs = [(p, jobs['medium'+str(i if case=='different' else 0)]) for i,p in enumerate(pages[:n])]
                for p, job in pairs:
                    # Vary the URL without introducing a new time range.
                    await p.goto('about:blank')
                    await measure(p, job, 'warm', lambda: p.goto(link(job)))
                    await p.get_by_text('Refresh', exact=True).first.wait_for()
                await asyncio.sleep(.5)
                with monitor(proc,log,label):
                    async def refresh(p, job):
                        button = p.get_by_text('Refresh',exact=True).first
                        return await measure(p,job,label,button.click)
                    for _ in range(10):
                        await asyncio.gather(*(refresh(p,j) for p,j in pairs))
                        await asyncio.sleep(.4)
                print('BROWSER', label)
            for p in pages:
                await p.close()
            for trial in range(3):
                p = await ctx.new_page()
                large = jobs['large']
                await measure(p, large, 'rapid-warm', lambda: p.goto(link(large)))
                await p.locator('.u-over').first.wait_for()
                await p.wait_for_timeout(600)
                with monitor(proc, log, f'rapid-{trial}'):
                    await rapid(p, large)
                await p.close()
        finally:
            await chrome.close()


def browser(work,jobs):
    with server(work,'browser') as (proc,log):
        with v.process(v.BINS/'huatuo-bamai','--config-dir',work,'--region','test','--disable-kubelet',
                       '--tools-bin-dir',v.BINS,'--bpf-dir',v.BINS.parent/'bpf',cwd=v.BINS.parent), v.process('yes'):
            v.wait_ready('http://127.0.0.1:19704/readyz', status=204)
            real = v.job()
            v.results(real)
        with v.blocked(v.MAIN, 'read'), v.grafana(work):
            asyncio.run(run(proc,log,jobs,real))
