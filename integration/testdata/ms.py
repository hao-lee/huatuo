#!/usr/bin/env python3
# Copyright 2026 The HuaTuo Authors.
# SPDX-License-Identifier: Apache-2.0
"""Real platform and Grafana acceptance test. Run only in an isolated CI VM.

Run as root at the repository root with the built Agent, apiserver and profiler
in _output/bin, BPF objects in _output/bpf, Docker, local Chrome, Playwright and
protobuf. Requires an isolated Elasticsearch on 127.0.0.1:19200 and free ports
12740, 19704 and 13000. Optionally set HUATUO_BROWSER_EVIDENCE for screenshots.
"""

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlencode, urlparse
from urllib.request import Request, urlopen

from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
from playwright.sync_api import sync_playwright

# Summary links filter by the host name recorded by the Agent.
NODE = os.uname().nodename
API = 'http://127.0.0.1:12740/v1/profiling'
ES = 'http://127.0.0.1:19200/'
MAIN = 'profiles-' + str(uuid.uuid4())
GRAFANA = 'http://127.0.0.1:13000'
BOARDS = Path('build/docker/grafana')
BINS = Path('_output/bin').resolve()
PROFILE = 'process_cpu:cpu:nanoseconds:cpu:nanoseconds'


def http(url, method='GET', body=None, token=None, status=200):
    headers = {}
    if token:
        headers['Authorization'] = 'Bearer ' + token
    if isinstance(body, bytes):
        headers['Content-Type'] = 'application/proto'
    elif body is not None:
        headers['Content-Type'] = 'application/json'
        body = json.dumps(body).encode()
    try:
        result = urlopen(Request(url, body, headers, method=method), timeout=35)
    except HTTPError as error:
        result = error
    with result:
        raw = result.read()
        assert result.status == status, (method, url, result.status, status, raw[:500])
        if 'json' in result.headers.get('Content-Type', ''):
            return json.loads(raw)
        return raw


def api(path, *args, token='owner', **kwargs):
    return http(API + path, *args, token=token, **kwargs)


def wait_ready(url, token=None, status=200):
    for _ in range(80):
        try:
            http(url, token=token, status=status)
            return
        except (OSError, AssertionError):
            time.sleep(.25)
    http(url, token=token, status=status)


@contextmanager
def process(*args, cwd=None):
    child = subprocess.Popen(args, cwd=cwd, stdout=subprocess.DEVNULL if args[0] == 'yes' else None)
    try:
        yield child
    finally:
        child.terminate()
        child.wait(timeout=30)


def configure(work):
    storage = f'''Address = "{ES.rstrip("/")}"
Username = "integration"
Password = "integration"
Index = "{MAIN}"
'''
    (work / 'huatuo-bamai.conf').write_text(f'''EnabledModules = ["tracing_status"]
[HTTPServer]
ListenAddress = "{NODE}:19704"
[HTTPServer.Auth]
BearerToken = "node"
[Profiling]
AggregationIntervalSeconds = 10
[Storage.LocalFile]
Path = ""
[Storage.Elasticsearch]
{storage}''')
    (work / 'huatuo-apiserver.conf').write_text(f'''[APIServer]
ListenAddress = "127.0.0.1:12740"
[Agent]
HTTPPort = 19704
[Agent.Auth]
BearerToken = "node"
[Jobs]
StoreDSN = "{work}/jobs.db"
[Jobs.Controller]
StatusPollIntervalSeconds = 1
[Grafana]
DashboardBaseURL = "{GRAFANA}/d"
[[Auth.Users]]
ID = "summary"
BearerToken = "summary"
Admin = true
[[Auth.Users]]
ID = "owner"
BearerToken = "owner"
Permissions = ["/v1/profiling", "/v1/profiling/**"]
[[Auth.Users]]
ID = "other"
BearerToken = "other"
Permissions = ["/v1/profiling", "/v1/profiling/**"]
[Elasticsearch]
{storage}''')


def job(mode):
    body = dict(hostname=NODE,duration_seconds=6,scope='host',type='cpu',language='c',mode=mode)
    task=api('', 'POST',body,status=201)['data']['request_id']
    for _ in range(100):
        current=api('/'+task)['data']
        if current['status']=='terminal':
            assert current['terminal']['outcome']=='completed', current
            print(mode,current['flamegraph_view_url'])
            return current
        time.sleep(.5)
    raise TimeoutError(task)

@contextmanager
def grafana(work):
    prov = work / 'provisioning'
    boards = prov / 'dashboards'
    boards.mkdir(parents=True)
    sources = prov / 'datasources'
    sources.mkdir()
    work.chmod(0o755)
    shutil.copy(BOARDS / 'dashboards/dashboad.yaml', boards)
    shutil.copy(BOARDS / 'dashboards/continuous-profiling.json', boards)
    # The original summary panels use their own data sources and identity.
    summary = (BOARDS / 'datasources/pyroscope.yaml').read_text()
    (sources / 'pyroscope.yaml').write_text(summary.replace('REPLACE_WITH_RANDOM_HEX', 'summary', 2).replace('REPLACE_WITH_RANDOM_HEX', 'owner'))
    es = (BOARDS / 'datasources/elasticsearch.yaml').read_text()
    (sources / 'elasticsearch.yaml').write_text(
        es.replace('http://localhost:9200', ES.rstrip('/')).replace('huatuo_bamai*', MAIN))
    container = subprocess.check_output([
        'docker', 'run', '-d', '--network=host', '-v', f'{prov}:/etc/grafana/provisioning:ro',
        '-e', 'GF_SERVER_HTTP_ADDR=127.0.0.1', '-e', 'GF_SERVER_HTTP_PORT=13000',
        '-e', 'GF_AUTH_ANONYMOUS_ENABLED=true', '-e', 'GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer',
        '-e', 'GF_PLUGINS_PREINSTALL_DISABLED=true',
        '-e', 'GF_INSTALL_PLUGINS=yesoreyeram-infinity-datasource 3.4.1,volkovlabs-echarts-panel 7.2.2',
        'grafana/grafana-oss:12.0.3'], text=True).strip()
    try:
        wait_ready(GRAFANA + '/api/dashboards/uid/continuous-profiling')
        yield
    except Exception:
        subprocess.run(['docker', 'logs', '--tail', '30', container], check=False)
        raise
    finally:
        subprocess.run(['docker', 'rm', '-f', container], check=True)


def panel_query(uid, kind=None):
    def matches(response):
        if '/api/ds/query' not in response.url:
            return False
        query = response.request.post_data_json['queries'][0]
        return query.get('datasource', {}).get('uid') == uid and (kind is None or query.get('queryType') == kind)
    return matches


def verify_summary(page, item):
    assert urlparse(item['flamegraph_view_url']).path == '/d/continuous-profiling'
    assert parse_qs(urlparse(item['flamegraph_view_url']).query)['var-hostname'] == [NODE]
    seen = []
    page.on('request', lambda r: seen.append(r.post_data_json['queries'][0]['datasource']['uid']) if '/api/ds/query' in r.url else None)
    with page.expect_response(panel_query('huatuo-apiserver-pyroscope', 'profile')) as graph:
        page.goto(item['flamegraph_view_url'])
    result = graph.value
    assert item['request_id'] in result.request.post_data_json['queries'][0]['labelSelector']
    assert result.ok, result.text()[:900]
    assert result.json()['results']['A']['frames'][0]['data']['values'][1][0] > 0
    assert 'huatuo-oncpu-recordings' not in seen, seen
    print('Summary loaded on Continuous Profiling without recording queries', flush=True)



def check(page,item):
    task=item['request_id']
    docs=http(ES+MAIN+'/_search','POST',dict(size=100,query={'term':{'tracer_id.keyword':task}}))['hits']['hits']
    hits=[]
    for d in docs:
        data=d['_source']['profile_data']
        p=data['profile']
        table=p['string_table']
        times=[]
        for sample in p.get('sample',[]):
            labels={table[l['key']]:l.get('num',table[l.get('str',0)]) for l in sample['label']}
            stamp=labels['__ts_ms']
            times.append(stamp)
            hits.append((stamp,sample['value'][0],labels['comm']))
        if times:
            assert min(times)==data['first_ms'] and max(times)==data['last_ms']
    print('ES windows',len(docs),'samples',len(hits))
    assert len(docs)>=4 and any(c=='yes' for _,_,c in hits)
    plot=page.locator('[data-griditem-key="grid-item-2"] .u-over').first
    def inspect(action,view,comm=None):
        with page.expect_response(panel_query('huatuo-apiserver-pyroscope','profile'),timeout=30000) as fg:
            action()
        response=fg.value
        params=response.request.post_data_json
        start,end=int(params['from']),int(params['to'])
        selector=params['queries'][0]['labelSelector']
        print(view,selector,start,end,end-start,response.status)
        if comm:
            assert 'comm="yes"' in selector,selector
        assert task in selector and response.ok,response.text()[:600]
        result=response.json()['results']['A']['frames'][0]['data']['values']
        assert '__ts_ms' not in str(result)
        want=sum(v for ms,v,c in hits if start<=ms<end and (not comm or c==comm))
        print('expected',want,'actual',result[1][0])
        assert want==result[1][0] and want>0
        if view in ("full", "second"):
            plot.wait_for(timeout=10000)
        page.wait_for_timeout(500)
        page.screenshot(path=os.environ['HUATUO_BROWSER_EVIDENCE']+'/'+view+'.png')
        return start,end,want
    start,end,total=inspect(lambda:page.goto(item['flamegraph_view_url']),'full')
    assert total==sum(v for _,v,_ in hits)
    def drag(left,right):
        box=plot.bounding_box()
        def x(t):return box['x']+box['width']*(t-start)/(end-start)
        y=box['y']+box['height']/2
        page.mouse.move(x(left),y)
        page.mouse.down()
        page.mouse.move(x(right),y,steps=12)
        page.mouse.up()
    from datetime import datetime
    uploads=[int(datetime.fromisoformat(d['_source']['uploaded_timestamp'].replace('Z','+00:00')).timestamp()*1000) for d in docs]
    center=min((t for t,v,c in hits if c=='yes' and all(abs(t-u)>100 for u in uploads)),key=lambda t:abs(t-(start+end)//2))
    start,end,part=inspect(lambda:drag(center-500,center+500),'second')
    assert part<total
    start,end,narrow=inspect(lambda:drag(center-20,center+20),'narrow')
    assert end-start<55 and narrow<part and start<=center<end
    assert not any(start<=u<=end for u in uploads),uploads
    print("No uploads in narrow selection",uploads)
    def choose_comm():
        page.get_by_role('button',name='Filter comm',exact=True).click()
        page.get_by_role('option',name='yes',exact=True).click()
    lo,hi,filtered=inspect(choose_comm,'filtered','yes')
    assert (lo,hi)==(start,end) and filtered<=narrow

def navigate(browser,item):
    page=browser.new_page(viewport={'width':1550,'height':1150})
    page.set_default_timeout(5000)
    base=GRAFANA+'/d/continuous-profiling/continuous-profiling?orgId=1&timezone=browser'
    hour=base+'&from=now-1h&to=now'
    blank='&var-region=&var-hostname=&var-scope=NOT%20_exists_:container_id&var-container_id=$__all&var-type=&var-task_id=&var-sample_filters='
    def report(case):
        page.wait_for_timeout(2200)
        print('NAV',case,page.url, page.locator('body').inner_text()[:430].replace('\n',' '))
        page.screenshot(path=os.environ['HUATUO_BROWSER_EVIDENCE']+'/'+case+'.png')
    def enter(case):
        page.locator('a[href*="/d/continuous-profiling"]').first.click()
        report(case)
    def back(case):
        before=page.evaluate('performance.timeOrigin')
        page.locator('a[href$="/dashboards"]').first.click()
        page.wait_for_timeout(800)
        enter(case)
        print('SPA',case,page.evaluate('performance.timeOrigin')==before)
    def recover(case):
        link=page.get_by_text('Find profiles in range',exact=True).first
        link.wait_for(timeout=10000)
        print('Link',link.evaluate('e => e.outerHTML').strip()[:400])
        with page.expect_popup(timeout=10000) as popup:
            link.click()
        fresh=popup.value
        fresh.wait_for_function("() => new URLSearchParams(location.search).get('var-hostname') === " +json.dumps(NODE),timeout=20000)
        fresh.wait_for_timeout(1000)
        print('Recovered',case,fresh.url,fresh.locator('body').inner_text()[:450])
        params=parse_qs(urlparse(fresh.url).query)
        assert params['var-region']==['test'] and params['var-type'][0].startswith('process_')
        assert params['from'][0]=='now-1h' or 3590000<int(params['to'][0])-int(params['from'][0])<3610000
        assert not params.get('var-sample_filters')
        fresh.screenshot(path=os.environ['HUATUO_BROWSER_EVIDENCE']+'/'+case+'-recovered.png')
        fresh.close()
    page.goto(hour+blank)
    report('blank')
    recover('blank')
    back('backblank')
    recover('backblank')
    page.goto(GRAFANA+'/dashboards')
    enter('fresh')
    assert parse_qs(urlparse(page.url).query)['var-hostname']==[NODE]
    page.goto(base+'&from=now-4h&to=now-3h')
    report('empty-range')
    page.locator('button[data-testid*="TimePicker"],button[data-testid*="Time picker"],button[aria-label*="Time range"],button[aria-label*="time range"]').first.click()
    page.get_by_text('Last 1 hour',exact=True).first.click()
    report('changed-hour')
    recover('changed-hour')
    page.close()

def run(work):
    configure(work)
    http(ES+MAIN,'PUT',json.loads(Path('docs/configuration/oncpu-ms.json').read_text()))
    with process(BINS/'huatuo-apiserver','--config-dir',work):
        wait_ready(API,'owner')
        with process(BINS/'huatuo-bamai','--config-dir',work,'--disable-kubelet','--region','test',
                     '--tools-bin-dir',BINS,'--bpf-dir',BINS.parent/'bpf',cwd=BINS.parent),process('yes'):
            wait_ready(f'http://{NODE}:19704/readyz',status=204)
            cpu=job('oncpu')
            off=job('offcpu')
        with grafana(work),sync_playwright() as pw:
            browser=pw.chromium.launch(executable_path=shutil.which('google-chrome'),args=['--no-sandbox'])
            page=browser.new_page(viewport={'width':1500,'height':1100})
            verify_summary(page,off)
            check(browser.new_page(viewport={'width':1500,'height':1100}),cpu)
            navigate(browser,cpu)
            browser.close()

Path(os.environ['HUATUO_BROWSER_EVIDENCE']).mkdir(exist_ok=True)
with tempfile.TemporaryDirectory() as tmp:
    run(Path(tmp))
