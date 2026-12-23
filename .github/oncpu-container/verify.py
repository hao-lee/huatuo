# Copyright 2026 The HuaTuo Authors.
# SPDX-License-Identifier: Apache-2.0
"""Cross-check two containers in one Pod against raw recordings and Grafana."""
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
from urllib.parse import parse_qs, urlparse, urlencode
from playwright.sync_api import sync_playwright
import verify_platform as v

evidence = Path(os.environ['HUATUO_BROWSER_EVIDENCE'])
evidence.mkdir(parents=True, exist_ok=True)
ssh = ['ssh', '-o', 'BatchMode=yes', '-i', os.environ['VM_SSH_KEY'], 'root@' + os.environ['VM_IP']]

def guest(command):
    return subprocess.check_output(ssh + ['cd /mnt/host && ' + command], text=True, timeout=45).strip()

def snapshot():
    return json.loads(guest("python3 .github/oncpu-container/snapshot.py"))

def evidence_json(name, obj):
    (evidence / (name + '.json')).write_text(json.dumps(obj, indent=2, sort_keys=True))

def capture(target, ids):
    body = dict(hostname='127.0.0.1', duration_seconds=5, scope='host',
                type='cpu', language='c', mode='oncpu', result_kind='recording')
    if target in ids:
        body.update(scope='container', container_id=ids[target])
    before = snapshot()
    item = v.api('', 'POST', body, status=201)['data']
    path = '/' + item['request_id']
    for _ in range(90):
        item = v.api(path)['data']
        if item['status'] == 'terminal':
            break
        time.sleep(.5)
    print('Task', target, item)
    assert item['terminal']['outcome'] == 'completed', item
    assert item['scope'] == body['scope'] and item.get('container_id') == ids.get(target)
    after = snapshot()
    assert after['uid'] == before['uid']
    ticks = {}
    workers = {}
    for name, expected_id in ids.items():
        first, last = (snap['containers'][name] for snap in (before, after))
        assert first['id'] == last['id'] == expected_id
        assert first['tasks'].keys() == last['tasks'].keys()
        ticks[name] = 0
        for tid, old in first['tasks'].items():
            new = last['tasks'][tid]
            for key in ['birth', 'pid', 'comm']:
                assert old[key] == new[key], (name, old, new)
            ticks[name] += new['ticks'] - old['ticks']
            workers[old['pid'], int(tid)] = (name, old['comm'])
        assert ticks[name] > 0, (name, ticks)
    print('Both active', target, ticks)
    evidence_json(target+'-tasks',dict(before=before,after=after,delta=ticks,item=item))
    v.verify_recording(item)
    trace = v.api(path + '/results/recording')
    rec = json.loads(subprocess.check_output(['_output/bin/decode'],input=trace))
    assert rec['TaskID'] == item['request_id'] and rec['Hits']
    assert before['ts'] <= rec['StartNS'] < rec['EndNS'] <= after['ts']
    counts = Counter()
    threads = Counter()
    frames = Counter()
    for hit in rec['Hits']:
        key = hit['PID'], hit['TID']
        owner, comm = workers.get(key, ('other', None))
        if comm is not None:
            assert comm == hit['Comm'], (key, comm, hit['Comm'])
        counts[owner] += hit['Count']
        threads[owner, *key, hit['Comm']] += hit['Count']
        for frame in hit['UserFrames'] or []:
            frames[frame['name']] += 1
    digest = hashlib.sha256(trace).hexdigest()
    print('Raw', target, dict(counts), 'dropped', rec['DroppedSamples'], 'weight',sum(h['WeightNS'] for h in rec['Hits']), 'bytes',len(trace),'sha256',digest)
    print('Workers', [(key,n) for key,n in threads.items() if key[0] != 'other'])
    print('Frames', frames.most_common(8))
    evidence_json(target+'-hits',dict(sha256=digest,recording=rec,counts=counts))
    if target == 'host':
        assert counts['a'] and counts['b'], counts
    else:
        assert set(counts) == {target} and counts[target] > 0, counts
    bounds = parse_qs(urlparse(item['result_url']).query)
    assert bounds['var-task_id'] == [item['request_id']]
    assert bounds['var-hostname'] == [v.NODE] and bounds['var-region']==['test'], bounds
    assert bounds['var-type']==['native.oncpu']
    assert bounds['var-container_id']==[ids.get(target,'$__all')], bounds
    assert bounds['var-scope']==[('' if target in ids else 'NOT ')+'_exists_:container_id'], bounds
    return dict(item=item,rec=rec,bounds=bounds,trace=trace)

def discover(data, ids):
    whole = {'from': int(data['host']['bounds']['from'][0])-1, 'to': int(data['b']['bounds']['to'][0])+1}
    def options(field, **kwargs):
        query = dict(whole,region='test',hostname=v.NODE,scope='container',field=field)
        query.update(kwargs)
        values = v.http('http://127.0.0.1:12740/v1/grafana/profiling/options?' + urlencode(query),token='owner')
        print('Options', query, values)
        return [v['value'] for v in values]
    assert sorted(options('container_id')) == sorted(ids.values())
    for name,cid in ids.items():
        assert options('profile_type', container_id=cid)==['native.oncpu']
        assert options('id', container_id=cid,type='native.oncpu')==[data[name]['item']['request_id']]
    assert options('id',scope='host',type='native.oncpu')==[data['host']['item']['request_id']]
    return whole

def raw_weight(rec, start, end, pid):
    lower = max(c['RealtimeBeforeNS'] - c['MonotonicNS'] for c in rec['Clocks'])
    upper = min(c['RealtimeAfterNS'] - c['MonotonicNS'] for c in rec['Clocks'])
    assert lower <= upper, (lower,upper)
    total = 0
    for h in rec['Hits']:
        if pid is not None and h['PID'] != pid:
            continue
        ns = h['KernelObservedNS']
        a = start*10**6 <= ns+lower < end*10**6
        b = start*10**6 <= ns+upper < end*10**6
        assert a == b, (h['PID'],ns,start,end)
        if a:
            total += h['WeightNS']
    return total

def inspect_browser(page, data, ids, whole):
    checks = []
    page.set_default_timeout(25000)
    plot = page.locator('[data-griditem-key="grid-item-2"] .u-over').first
    def inspect(name, action, view, pid=None, expect_cid=True):
        item = data[name]['item']
        task = item['request_id']
        selector = '{id="' + task + '"' + (f',pid="{pid}"' if pid else '') + '}'
        def response(kind):
            matches = v.panel_query('huatuo-oncpu-recordings',kind)
            return lambda r: matches(r) and r.request.post_data_json['queries'][0]['labelSelector'] == selector
        print('Inspect',view,selector)
        with page.expect_response(response('profile')) as fg, page.expect_response(response('metrics')) as ts:
            action()
        params = fg.value.request.post_data_json
        start,end = int(params['from']),int(params['to'])
        for r in [fg.value,ts.value]:
            assert r.ok, r.text()[:700]
            q=r.request.post_data_json
            assert (int(q['from']),int(q['to']))==(start,end)
        graph = fg.value.json()['results']['A']['frames'][0]['data']['values']
        points = ts.value.json()['results']['A']['frames'][0]['data']['values']
        request = v.Query(profile=v.PROFILE,selector=selector,start=start,end=end)
        weight = v.Reply.FromString(v.api(v.RPC+'SelectMergeStacktraces','POST',request.SerializeToString())).graph.total
        raw = raw_weight(data[name]['rec'], start, end, pid)
        assert 0 < weight == raw == graph[1][0] == sum(graph[2]) == sum(points[1]), (weight,raw,graph[1][0],sum(graph[2]),sum(points[1]))
        plot.wait_for()
        page.get_by_role('button',name='Filter pid', exact=True).wait_for()
        page.wait_for_timeout(700)
        url = parse_qs(urlparse(page.url).query)
        if expect_cid and name in ids:
            assert url.get('var-container_id') == [ids[name]],url
        if 'var-task_id' in url:
            assert url['var-task_id'] == [task],url
        page.locator('[data-griditem-key="grid-item-1"]').get_by_text(task,exact=False).first.wait_for()
        page.screenshot(path=evidence/(view+'.png'))
        check=dict(view=view,selector=selector,start=start,end=end,weight=weight,points=len(points[0]),url=page.url)
        print('Grafana',check)
        checks.append(check)
        evidence_json('browser',checks)
        return start,end,weight

    def choose(label, value):
        page.get_by_text(label,exact=True).first.locator('..').get_by_role('combobox').click()
        page.get_by_text(value,exact=True).last.click()

    for name in ['a','b']:
        inspect(name,lambda: page.goto(data[name]['item']['result_url']),name+'-link')
    bare=v.GRAFANA+'/d/continuous-profiling?'+urlencode(whole)
    inspect('host',lambda:page.goto(bare),'host')
    inspect('b',lambda:choose('Scope','container'),'all-containers',expect_cid=False)
    for n,name in enumerate(['a','b','a']):
        start,end,weight = inspect(name,lambda:choose('Container ID',ids[name]),f'select-{n}-{name}')
        assert (start,end)==(whole['from'],whole['to'])
        if name!='b':
            continue
        def select_pid():
            page.get_by_role('button',name='Filter pid',exact=True).click()
            page.get_by_role('option',name=str(pid),exact=True).click()
        pids = Counter(h['PID'] for h in data['b']['rec']['Hits'])
        assert len(pids)>=2, pids
        pid = pids.most_common(1)[0][0]
        l,r,filtered=inspect('b',select_pid,'b-pid',pid)
        assert (l,r)==(start,end) and filtered<weight
        pid2 = pids.most_common(2)[1][0]
        wrong = v.Query(profile=v.PROFILE,selector='{id="'+data['a']['item']['request_id']+f'",pid="{pid2}"'+'}',start=start,end=end)
        assert v.Reply.FromString(v.api(v.RPC+'SelectMergeStacktraces','POST',wrong.SerializeToString())).graph.total==0
        print('Other container PID gives zero',pid2)
    # Use B's own time range to position a second, narrower selection.
    start,end,total=inspect('b',lambda:page.goto(data['b']['item']['result_url']),'b-again')
    pid=pid2
    start,end,filtered=inspect('b',select_pid,'b-filtered',pid2)
    def drag():
        rect=plot.bounding_box()
        y=rect['y']+rect['height']/2
        page.mouse.move(rect['x']+.35*rect['width'],y)
        page.mouse.down()
        page.mouse.move(rect['x']+.65*rect['width'],y,steps=10)
        page.mouse.up()
        page.mouse.move(510,39)
    lo,hi,part=inspect('b',drag,'b-narrow',pid2)
    assert start<lo<hi<end and 0<part<filtered<total

def run(work):
    v.NODE = '127.0.0.1'
    v.configure(work)
    guest_hostname = guest('hostname')
    # Use the same shipped kubelet synchronization settings as the VM integration tests.
    subprocess.run(['scp','-i',os.environ['VM_SSH_KEY'],str(work/'huatuo-bamai.conf'),
                    ssh[-1]+':/mnt/host/_output/huatuo-bamai.conf'],check=True)
    subprocess.run(ssh + ['cd /mnt/host && bash .github/oncpu-container/prepare.sh'],check=True,timeout=220)
    v.wait_ready("http://127.0.0.1:19704/readyz",status=204)
    before = snapshot()
    ids={name:c['id'] for name,c in before['containers'].items()}
    print('Pod',before['uid'],'containers',ids)
    for cid in ids.values():
        url='http://127.0.0.1:19704/v1/containers/'+cid
        for _ in range(55):
            try:
                if v.http(url,token='node')['data']['id']==cid:
                    print('Discovered',cid)
                    break
            except AssertionError:
                pass
            time.sleep(1)
        else:
            raise AssertionError(v.http(url,token='node'))
    v.NODE=guest_hostname
    with v.process(v.BINS/'huatuo-apiserver','--config-dir',work):
        v.wait_ready(v.API,'owner')
        data={name:capture(name,ids) for name in ['host','a','b']}
        print(guest('systemctl stop huatuo-ci-agent && systemctl show huatuo-ci-agent -p ActiveState || true'))
        assert guest('pgrep -x huatuo-bamai || true')==''
        print('Agent offline')
        for name,d in data.items():
            assert v.api('/'+d['item']['request_id']+'/results/recording')==d['trace']
        print('Three recordings intact offline')
        v.http(v.ES+v.RECORDINGS+'/_refresh','POST')
        whole = discover(data,ids)
        with v.grafana(work), sync_playwright() as pw:
            browser=pw.chromium.launch(executable_path=shutil.which('google-chrome'),args=['--no-sandbox'])
            page=browser.new_page(viewport={'width':1500,'height':1050})
            def log_query(r):
                if '/api/ds/query' in r.url:
                    q=r.request.post_data_json['queries'][0]
                    print('Data source',r.status,q.get('queryType'),q.get('labelSelector',q.get('url','')))
                    if not r.ok:
                        print(r.text()[:500])
            page.on('response',log_query)
            try:
                inspect_browser(page,data,ids,whole)
            except Exception:
                print('Failed at',page.url)
                page.screenshot(path=evidence/'failure.png')
                raise
            finally:
                browser.close()

if __name__=='__main__':
    v.http(v.ES+v.RECORDINGS,'PUT',json.loads(Path('docs/configuration/fine-grained-recordings.json').read_text()))
    v.http(v.ES+v.MAIN,'PUT',{'settings':{'number_of_replicas':0}})
    with tempfile.TemporaryDirectory() as d:
        run(Path(d))
    print('PASS same-Pod container isolation, discovery and Grafana')
