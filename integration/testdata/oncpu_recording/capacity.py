"""Isolated runner only: real single-output transport, storage, and historical queries."""
import concurrent.futures
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from contextlib import contextmanager, ExitStack
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import psutil
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
import verify_platform as v
from capacity_sizes import size

GROUP = sys.argv[1]
CASES = {
    'disk': [(256,99,10,512,32,'spread'), (512,99,10,1,8,'cpu'),
             (256,99,10,512,32,'spread'), (512,99,10,1,8,'cpu')],
    'disklive': [(0,99,5,0,0,'live'), (0,99,30,0,0,'live'), (256,99,10,128,32,'cpu')],
    'diskwide': [(512,99,10,128,32,'cpu'), (256,99,30,128,8,'cpu'), (400,100,26,1,8,'cpu')],
    'read': [(64,99,10,128,8,'cpu'), (256,99,10,128,8,'cpu'), (256,99,10,128,32,'cpu')],
    'large': [(256,99,30,128,8,'cpu'), (400,100,25,1,8,'cpu')],
    'grouped': [(256,99,30,1,8,'cpu'), (256,99,30,128,8,'cpu'),
                (256,99,10,128,32,'cpu'), (256,99,10,512,32,'cpu')],
    'burst': [(512,99,10,1,8,'cpu'), (512,99,10,128,32,'cpu'),
              (512,99,11,128,32,'cpu'), (512,199,3,1,8,'cpu'),
              (512,199,3,1,8,'cpu'), (512,199,3,1,8,'cpu')],
    'spread': [(256,99,10,128,8,'spread'), (256,99,10,128,32,'spread'),
               (256,99,10,512,32,'spread'), (256,99,10,128,32,'cpu')],
    'repeat': [(512,99,10,1,8,'tick'), (512,99,10,1,8,'cpu'),
               (512,99,10,1,8,'tick'), (512,99,10,1,8,'cpu')],
    'duration': [(64,99,60,128,8,'cpu'), (64,99,10,128,32,'cpu')],
    'live': [(0,99,5,0,0,'live'), (0,99,30,0,0,'live')],
    'long': [(64,99,10,1,8,'tick'), (64,99,10,128,8,'tick'),
             (64,99,60,1,8,'tick'), (64,99,60,128,8,'tick')],
    'wide': [(256,99,10,128,8,'tick'), (256,99,30,1,8,'tick'),
             (256,99,30,128,8,'tick'), (512,99,10,1,8,'tick'), (512,99,20,1,8,'tick')],
    'depth': [(256,99,10,128,32,'tick'), (256,99,10,512,32,'tick'),
              (256,199,5,128,8,'tick'), (512,199,3,1,8,'tick'), (512,199,3,512,32,'tick')],
    'limits': [(400,100,25,1,8,'cpu'), (400,100,26,1,8,'cpu'),
               (512,99,20,1,8,'cpu'), (256,99,10,128,8,'cpu')],
}

def log(kind, **data):
    item = dict(case=case, shape=shape, kind=kind, **data)
    print('MEASURE', json.dumps(item), flush=True)
    with open('measurements/'+GROUP+'.jsonl','a') as f:
        print(json.dumps(item), file=f)

def cpu_ms(proc):
    clock = proc.cpu_times()
    return round(1000*(clock.user+clock.system))

def hwm_kib(proc):
    return int(re.search(r'VmHWM:\s+(\d+)',Path('/proc/%d/status'%proc.pid).read_text())[1])

def stats():
    return v.http(v.ES+v.RECORDINGS+'/_stats/docs,store,get')['_all']['primaries']

def segment_stats():
    shards=v.http(v.ES+v.RECORDINGS+'/_segments')['indices'][v.RECORDINGS]['shards']
    shard,=shards['0']
    segments=list(shard['segments'].values())
    return dict(documents=sum(s['num_docs'] for s in segments),
                bytes=sum(s['size_in_bytes'] for s in segments),count=len(segments))

def verify_storage(first):
    # A flush can leave the initially reported store size behind the segments.
    # Take a second sample without changing any documents.
    initial=segment_stats()
    time.sleep(12)
    st=stats()
    final=segment_stats()
    log('storage',initial=initial,final=final,stored=st['store']['size_in_bytes'])
    assert initial['documents']==final['documents']==first['docs']['count']==st['docs']['count']
    if final['documents']:
        assert final['bytes']>0

def command(name,test,**opts):
    cmd = [v.BINS/name,'-test.run=^'+test+'$', '-test.v','-test.timeout=4m']
    result = subprocess.run(cmd,env=dict(os.environ, CAPACITY_CI='1',**opts),text=True,
                            stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=250)
    if result.returncode:
        raise RuntimeError(result.stdout[-2500:])
    return result.stdout

@contextmanager
def app(work,name,extra=()):
    path = work/(name+'.log')
    with path.open('a') as f:
        proc = psutil.Popen([v.BINS/name,'--config-dir',work,*extra],cwd=v.BINS.parent, stdout=f,stderr=subprocess.STDOUT)
        try:
            if name=='huatuo-bamai':
                v.wait_ready('http://127.0.0.1:19704/readyz',status=204)
            else:
                v.wait_ready(v.API,'owner')
            yield proc
        except BaseException:
            print(path.read_text()[-2500:])
            raise
        finally:
            proc.terminate()
            proc.wait(timeout=30)

def run_live(work,seconds):
    # Real BPF, platform, and Agent launch, with one yes per available CPU.
    with app(work,'huatuo-apiserver'), ExitStack() as controls:
        n = len(os.sched_getaffinity(0))
        for _ in range(n):
            controls.enter_context(v.process('yes'))
        start=time.monotonic()
        req = dict(hostname='127.0.0.1',duration_seconds=seconds,scope='host',type='cpu',language='c',
                   mode='oncpu',result_kind='recording')
        task = v.api('','POST',req,status=201)['data']['request_id']
        while time.monotonic()-start < seconds+75:
            item = v.api('/'+task)['data']
            if item['status']=='terminal':
                assert item['terminal']['outcome']=='completed',item
                log('live',task=task,cpus=n,job_ms=round(1000*(time.monotonic()-start)))
                return task
            time.sleep(.25)
        raise TimeoutError(task)

def send(work):
    cpus,hz,seconds,stacks,depth,order=shape
    live = order=='live'
    if not live:
        task=re.search(r'^JOB (.+)$',command('seed','TestCapacityJob',CAPACITY_DIR=str(work),DURATION=str(seconds)),re.M)[1]
        plan=size(shape,task)
        log('plan',**{k:x for k,x in plan.items() if k!='shape'})
    err='<nil>'
    extra=['--region','test','--disable-kubelet','--tools-bin-dir',v.BINS,'--bpf-dir',v.BINS.parent/'bpf']
    with app(work,'huatuo-bamai',extra) as agent:
        cpu = cpu_ms(agent)
        if live:
            task=run_live(work,seconds)
        else:
            result=command('measure','TestCapacity',SHAPE=' '.join(map(str,shape)),CAPTURE_ID=task)
            sent,batches,elapsed,err = re.search(r'^DELIVERY (.+)$',result,re.M)[1].split(' ',3)
            log('delivery',task=task,sent=int(sent),batches=int(batches),ms=int(elapsed),error=err)
        time.sleep(.45)
        log('agent',cpu_ms=cpu_ms(agent)-cpu,peak_kib=hwm_kib(agent))
    # No Agent can be used by the queries below.
    url = v.ES + v.RECORDINGS
    v.http(url+'/_refresh','POST')
    v.http(url+'/_flush','POST')
    st=stats()
    if GROUP.startswith('disk'):
        verify_storage(st)
    published=err=='<nil>'
    meta=v.http(url+'/_doc/'+task+':native.oncpu:1:published', status=200 if published else 404)
    doc=meta.get('_source',{})
    log('index',published=published,raw=doc.get('total_bytes'),blocks=doc.get('block_count'),
        docs=st['docs']['count'],stored=st['store']['size_in_bytes'],bounds=doc.get('time_range'))
    if published:
        if not live:
            assert doc['total_bytes']==plan['raw'],(doc,plan)
            assert plan['hits']<=1_000_000 and plan['raw']<=64*1024*1024
        assert doc['block_count']+1==st['docs']['count']
        return task,doc
    assert not live and any(token in err for token in ['hits','bytes','queue full']),err
    if 'hits' in err: assert plan['hits']>1_000_000
    if 'bytes' in err: assert plan['raw']>64*1024*1024
    return None,None

def series_response():
    schema = descriptor_pb2.FileDescriptorProto(name='points.proto', syntax='proto3')
    point = schema.message_type.add(name='Point')
    point.field.add(name='value', number=1, type=1, label=1)
    point.field.add(name='timestamp', number=2, type=3, label=1)
    schema.message_type.add(name='Series').field.add(name='points', number=2, type=11, type_name='.Point', label=3)
    schema.message_type.add(name='Response').field.add(name='series', number=1, type=11, type_name='.Series', label=3)
    pool = descriptor_pool.DescriptorPool()
    pool.Add(schema)
    return message_factory.GetMessageClass(pool.FindMessageTypeByName('Response'))

Series=series_response()

def panel(task,api,start,end,barrier):
    q=v.Query(profile=v.PROFILE,selector='{id="'+task+'"}',start=start,end=end)
    if api=='SelectSeries': q.step=.01
    barrier.wait(timeout=10)
    before=time.monotonic()
    raw=v.api(v.RPC+api,'POST',q.SerializeToString())
    ms=round(1000*(time.monotonic()-before),2)
    if api=='SelectSeries':
        w=sum(p.value for s in Series.FromString(raw).series for p in s.points)
    else:
        w=v.Reply.FromString(raw).graph.total
    return ms,int(w)

def queries(work,task,doc):
    cpus,hz,seconds,stacks,depth,order=shape
    live=order=='live'
    with app(work,'huatuo-apiserver') as ap:
        before = stats()['get']['total']
        item=v.api('/'+task)['data']
        assert stats()['get']['total']==before+1,item
        params=parse_qs(urlparse(item['result_url']).query)
        lower,upper=int(params['from'][0]),int(params['to'][0])
        assert lower==doc['time_range']['start_unix_ns']//1_000_000
        assert upper==doc['time_range']['end_unix_ns']//1_000_000+1
        if not live:
            assert lower==1735732800000 and upper-lower==seconds*1000+1
        full=None
        for name,delta in [('full',None),('20ms-a',0),('20ms-b',30),('20ms-c',60)]:
            start=lower if delta is None else lower+seconds*500+delta
            end=upper if delta is None else start+20
            before=stats()['get']['total']
            rss=ap.memory_info().rss//1024
            cpu=cpu_ms(ap)
            barrier=threading.Barrier(2)
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                results=list(pool.map(lambda api:panel(task,api,start,end,barrier),['SelectSeries','SelectMergeStacktraces']))
            cost=cpu_ms(ap)-cpu
            count=stats()['get']['total']-before
            assert results[0][1]==results[1][1],results
            weight=results[0][1]
            if delta is None: full=weight
            if not live:
                ticks=sum((start-lower)*1_000_000 <= (2*i+1)*500_000_000//hz < (end-lower)*1_000_000
                          for i in range(seconds*hz))
                assert weight==ticks*cpus*(1_000_000_000//hz),(weight,ticks,cpus,hz)
            log('pair',view=name,start=start,end=end,weight_ns=weight,series_ms=results[0][0],
                graph_ms=results[1][0],cpu_ms=cost,peak_kib=hwm_kib(ap),before_kib=rss,gets=count)
        if live:
            trace=work/'original.pftrace'
            trace.write_bytes(v.api('/'+task+'/results/recording'))
            assert trace.stat().st_size==doc['total_bytes']
            reply=command('measure','TestCapacity',CHECK_TRACE=str(trace),LIVE='1')
            key,hits,dropped,weight,active,paths,freq=re.search(r'^TRACE (.+)$',reply,re.M)[1].split()
            assert key==task and int(weight)==full
            log('trace',hits=int(hits),lost=int(dropped),total=int(weight),cpus=int(active),stacks=int(paths),hz=int(freq))

def measure_read(task,doc):
    lower=doc['time_range']['start_unix_ns']//1_000_000
    upper=doc['time_range']['end_unix_ns']//1_000_000+1
    middle=lower+shape[2]*500
    before=stats()['get']['total']
    result=command('seed','TestCapacityRead',CAPACITY_INDEX=v.RECORDINGS,CAPACITY_MAIN=v.MAIN,
                   CAPACITY_TASK=task,CAPACITY_TIMES=f'{lower} {upper} {middle}')
    assert stats()['get']['total']-before==3*(doc['block_count']+1)
    lines=re.findall(r'^PHASE (.+)$',result,re.M)
    assert len(lines)==6,result
    for line in lines:
        i,raw,hits,start,end,weight,read,decode,series,graph=map(int,line.split())
        assert raw==doc['total_bytes'] and hits==shape[0]*shape[1]*shape[2]
        log('phase',trial=i,start=start,end=end,weight_ns=weight,read_us=read,decode_us=decode,
            series_us=series,graph_us=graph)

def run():
    v.RECORDINGS='capacity-'+str(uuid.uuid4())
    v.MAIN='main-'+str(uuid.uuid4())
    mapping=json.loads(Path('docs/configuration/fine-grained-recordings.json').read_text())
    mapping['settings']=dict(number_of_shards=1,number_of_replicas=0,refresh_interval='-1')
    with ExitStack() as stack:
        for name,schema in [(v.RECORDINGS,mapping),(v.MAIN,{'settings':{'number_of_replicas':0}})]:
            v.http(v.ES+name,'PUT',schema)
            stack.callback(v.http,v.ES+name,'DELETE')
        work=Path(stack.enter_context(tempfile.TemporaryDirectory()))
        v.configure(work)
        task,doc=send(work)
        if task:
            with v.blocked(v.MAIN,'read'):
                queries(work,task,doc)
                if GROUP in ('read','large'):
                    measure_read(task,doc)
        elif GROUP in ('read','large'):
            raise RuntimeError('phase input did not reach ES')

if __name__=='__main__':
    for i,shape in enumerate(CASES[GROUP]):
        case=GROUP+str(i)
        run()
        log('done')
