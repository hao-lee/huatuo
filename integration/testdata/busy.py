#!/usr/bin/env python3
# Copyright 2026 The HuaTuo Authors.
# SPDX-License-Identifier: Apache-2.0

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
    child = subprocess.Popen(args, cwd=cwd, stdout=subprocess.DEVNULL if args[0] == "taskset" else None)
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
    body = dict(hostname=NODE,duration_seconds=seconds,scope='host',type='cpu',language='c',mode=mode)
    task=api('', 'POST',body,status=201)['data']['request_id']
    for _ in range(300):
        current=api('/'+task)['data']
        if current['status']=='terminal':
            assert current['terminal']['outcome']=='completed', current
            print(mode,current['flamegraph_view_url'])
            return current
        time.sleep(.5)
    raise TimeoutError(task)


from collections import Counter
from contextlib import ExitStack
seconds=int(sys.argv[1])
cpus=sorted(os.sched_getaffinity(0))
mapping=json.loads(Path('docs/configuration/oncpu-ms.json').read_text())
mapping['settings']={'number_of_shards':1,'number_of_replicas':0,'refresh_interval':'250ms'}

def ticks():
    data={}
    for line in Path('/proc/stat').read_text().splitlines():
        row=line.split()
        if row[0].startswith('cpu') and row[0][3:].isdigit():
            v=list(map(int,row[1:9]))
            data[int(row[0][3:])]=(sum(v),v[3]+v[4])
    return data

def capture(work):
    configure(work)
    http(ES+MAIN,'PUT',mapping)
    with ExitStack() as stack:
        stack.enter_context(process(BINS/'huatuo-apiserver','--config-dir',work))
        wait_ready(API,'owner')
        stack.enter_context(process(BINS/'huatuo-bamai','--config-dir',work,'--disable-kubelet','--region','test',
                        '--tools-bin-dir',BINS,'--bpf-dir',BINS.parent/'bpf',cwd=BINS.parent))
        wait_ready(f'http://{NODE}:19704/readyz',status=204)
        workers=[stack.enter_context(process('taskset','-c',str(cpu),'nice','-n','10','yes')) for cpu in cpus]
        before=ticks()
        item=job("oncpu")
        after=ticks()
        assert all(w.poll() is None for w in workers)
    busy={c:round(1-(after[c][1]-before[c][1])/(after[c][0]-before[c][0]),4) for c in cpus}
    task=item['request_id']
    docs=http(ES+MAIN+'/_search','POST',dict(size=200,query={'term':{'task_id.keyword':task}}))['hits']['hits']
    docs=[d['_source'] for d in docs if d['_source'].get('profile_data',{}).get('profile')]
    docs.sort(key=lambda d:d['uploaded_timestamp'])
    counts,loads,drops=Counter(),Counter(),Counter()
    for doc in docs:
        data=doc['profile_data']
        drops.update((data.get('metrics') or {}).get('dropped_samples') or {})
        p=data['profile']
        for sample in p.get('sample',[]):
            v=labels(sample,p['string_table'])
            cpu=int(v['cpu'])
            counts[cpu]+=1
            if v['comm']=='yes': loads[cpu]+=1
    print('BUSY REAL',seconds,'busy_fraction',busy,'windows',len(docs),'samples',counts,'yes',loads,'drops',drops,'average Hz',sum(counts.values())/len(cpus)/seconds)
    assert min(busy.values())>.9 and min(loads[c] for c in cpus)>seconds*60
    assert sum(counts.values())>len(cpus)*seconds*90
    return docs

def labels(s,t):
    return {t[l['key']]:l.get('num',t[l.get('str',0)]) for l in s['label']}

def probe(**params):
    subprocess.run([BINS/'cost','-test.run=^TestBusyCPUCost$','-test.timeout=6m'],check=True,
                   env=dict(os.environ,PROBE=json.dumps(params)))

def replay(work,docs,timed):
    task=str(uuid.uuid4())
    index='busy-'+task
    http(ES+index,'PUT',mapping)
    path=work/'input.json'
    copies={cpu:list(range(i,128,len(cpus))) for i,cpu in enumerate(cpus)}
    first=min(d['profile_data']['first_ms'] for d in docs if d['profile_data'].get('first_ms'))
    lo=first+seconds*500
    hi=lo+40
    n=full=narrow=0
    pid=None
    with path.open('w') as out:
        for doc in docs:
            p=doc['profile_data']['profile']
            t=p['string_table']
            base=len(t)
            seen={}
            for s in p.get('sample',[]):
                v=labels(s,t)
                if v['comm']=='yes': pid=v['pid']
                cpu=int(v['cpu'])
                if cpu not in copies: continue
                stamp=v['__ts_ms']
                for dst in copies[cpu]:
                    weight=s['value'][0]
                    full+=weight
                    if lo<=stamp<hi: narrow+=weight
                    labs=[(dict(l,str=base+dst) if t[l['key']]=='cpu' else l) for l in s['label'] if timed or t[l['key']]!='__ts_ms']
                    key=(tuple(s.get('location_id',[])),tuple(tuple(sorted(l.items())) for l in labs))
                    if key in seen:
                        seen[key]['value'][0]+=weight
                    else:
                        seen[key]=dict(s,label=labs,value=[weight])
            n+=len(seen)
            target=dict(doc,id=str(uuid.uuid4()),task_id=task,tracer_id=task,
                   profile_data=dict(profile_type=PROFILE,profile=dict(p,string_table=t+list(map(str,range(128))),sample=list(seen.values()))))
            out.write(json.dumps(target,separators=(',',':'))+'\n')
    start=time.monotonic()
    probe(Index=index,Task=task,Mode='save',Path=str(path))
    save=time.monotonic()-start
    http(ES+index+'/_refresh','POST')
    http(ES+index+'/_forcemerge?max_num_segments=1&flush=true','POST')
    stats=http(ES+index+'/_stats/store,docs')['_all']['primaries']
    print('BUSY STORE',seconds,'timed',timed,'samples',n,'input_bytes',path.stat().st_size,'ES_bytes',stats['store']['size_in_bytes'],'ES_docs',stats['docs']['count'],'write_s',round(save,2))
    assert stats['docs']['count']==len(docs)+1
    assert pid and narrow>0
    output=work/'result.json'
    failed=[]
    tests=[('full',0,4102444800000,full)]
    if timed: tests+=[('labels',0,4102444800000,128),('pid',0,4102444800000,None),('40ms',lo,hi,narrow)]
    for mode,a,b,want in tests:
        output.unlink(missing_ok=True)
        probe(Index=index,Task=task,Mode=mode,Path=str(output),Start=a,End=b,PID=pid if mode=='pid' else '')
        r=json.loads(output.read_text())
        print('BUSY QUERY',seconds,'timed',timed,mode,'expected',want,r)
        if n>1000000 and mode!='40ms':
            if '1000000 samples' not in r['error']: failed.append(mode)
        elif r['error'] or (want is not None and r['total']!=want) or r['total']<=0:
            failed.append(mode)
    assert not failed,failed
    if timed: assert (n>1000000)==(seconds==90)

with tempfile.TemporaryDirectory() as tmp:
    work=Path(tmp)
    docs=capture(work)
    replay(work,docs,False)
    replay(work,docs,True)
