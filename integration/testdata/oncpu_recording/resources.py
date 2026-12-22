#!/usr/bin/env python3
# Copyright 2026 The HuaTuo Authors.
# SPDX-License-Identifier: Apache-2.0
"""CI-only measurements on a disposable runner. See oncpu-resources.yml."""

import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import psutil
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

import verify_platform as v

OUTPUT = Path('measurements').resolve()
WALL = 1735732800000
CLOCK = time.perf_counter
ROUTES = {'metrics': 'SelectSeries', 'profile': 'SelectMergeStacktraces'}


def save(category, **values):
    record = dict(category=category, **values)
    with (OUTPUT / 'rows.jsonl').open('a') as f:
        print(json.dumps(record), file=f)


def stats(index):
    return v.http(v.ES + index + '/_stats/docs,store,get')['_all']['primaries']


def fixture(work, test):
    env = dict(os.environ, RESOURCE_WORK=str(work), HUATUO_TEST_ES=v.ES.rstrip('/'),
               HUATUO_TEST_AGENT=str(v.BINS / 'huatuo-bamai'), HUATUO_TEST_PROFILER=str(v.BINS / 'profiler'),
               RESOURCE_MAIN=v.MAIN, RESOURCE_RECORDINGS=v.RECORDINGS)
    with (OUTPUT / 'fixture.log').open('w') as log:
        cmd = [v.BINS / 'fixtures', '-test.v', '-test.run', '^TestResource' + test + '$',
               '-test.timeout', '8m']
        with subprocess.Popen(cmd, cwd=v.BINS.parent, env=env, stdout=log, stderr=subprocess.STDOUT) as child:
            status = child.wait()
    data = (OUTPUT / 'fixture.log').read_text()
    if status:
        print(data[-3600:])
        raise subprocess.CalledProcessError(status, cmd)
    return data


def disk(kind, tasks, raw_bytes):
    url = v.ES + v.RECORDINGS
    v.http(url + '/_refresh', 'POST')
    v.http(url + '/_flush', 'POST')
    size = stats(v.RECORDINGS)
    print('primary storage', kind, tasks, raw_bytes, size['docs']['count'], size['store']['size_in_bytes'])
    save('disk', kind=kind, jobs=tasks, bytes=raw_bytes, docs=size['docs']['count'],
         store_bytes=size['store']['size_in_bytes'])


def prepare(work):
    with v.process(v.BINS / 'huatuo-bamai', '--config-dir', work, '--region', 'test', '--disable-kubelet',
                   '--tools-bin-dir', v.BINS, '--bpf-dir', v.BINS.parent / 'bpf', cwd=v.BINS.parent):
        v.wait_ready('http://127.0.0.1:19704/readyz', status=204)
        text = fixture(work, 'Fixtures')
    jobs = {}
    for line in re.findall(r'^FIXTURE (.+)$', text, re.M):
        name, job_id, cpus, stacks, size = line.split()
        jobs[name] = dict(id=job_id, cpus=int(cpus), stacks=int(stacks), size=int(size))
        save('fixture', name=name, **jobs[name])
        print('FIXTURE', line)
    assert len(jobs) == 7
    disk('synthetic', len(jobs), sum(j['size'] for j in jobs.values()))
    return jobs


@contextmanager
def server(work, label, executable='huatuo-apiserver'):
    log = OUTPUT / (label + '.log')
    with log.open('w') as out:
        child = subprocess.Popen([v.BINS / executable, '--config-dir', work], stdout=out, stderr=subprocess.STDOUT)
        try:
            v.wait_ready(v.API, 'owner')
            yield psutil.Process(child.pid), log
        finally:
            child.terminate()
            child.wait(timeout=30)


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


SeriesResponse = series_response()


def expected(job, start, end):
    # Each simulated CPU has one hit at 5, 15, ... 9995 ms.
    def earlier(t):
        return max(0, min(1000, (t - WALL + 4)//10))
    return (earlier(end) - earlier(start)) * job['cpus'] * 10_000_000


def rpc(job, panel, start, end, barrier):
    query = v.Query(profile=v.PROFILE, selector='{id="' + job['id'] + '"}', start=start, end=end)
    if panel == 'metrics':
        query.step = .01
    req = Request(v.API + v.RPC + ROUTES[panel], query.SerializeToString(),
                  {'Content-Type': 'application/proto', 'Authorization': 'Bearer owner'})
    barrier.wait(timeout=15)
    begin = CLOCK()
    try:
        response = urlopen(req, timeout=36)
    except HTTPError as error:
        response = error
    except TimeoutError:
        return dict(panel=panel, code='timeout', ms=1000*(CLOCK()-begin))
    with response:
        body = response.read()
        elapsed = 1000*(CLOCK()-begin)
        if response.status == 200:
            if panel == 'metrics':
                weight = sum(p.value for p in SeriesResponse.FromString(body).series[0].points)
            else:
                weight = v.Reply.FromString(body).graph.total
            assert weight == expected(job, start, end), (panel, weight, start, end)
        elif response.status != 503:
            raise AssertionError((response.status, body[:256]))
        return dict(panel=panel, code=response.status, ms=elapsed)


def cpu_ms(proc):
    t = proc.cpu_times()
    return 1000 * (t.user + t.system)


def hwm(proc):
    return int(re.search(r'VmHWM:\s+(\d+)', Path(f'/proc/{proc.pid}/status').read_text())[1])


@contextmanager
def monitor(proc, log, label):
    offset = log.stat().st_size
    before = stats(v.RECORDINGS)['get']['total']
    cpu = cpu_ms(proc)
    rss = proc.memory_info().rss
    stop = threading.Event()
    peak = [rss]
    def sample():
        while not stop.wait(.01):
            peak[0] = max(peak[0], proc.memory_info().rss)
    thread = threading.Thread(target=sample)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()
        used = cpu_ms(proc)-cpu
        reads = stats(v.RECORDINGS)['get']['total'] - before
        with log.open('rb') as f:
            f.seek(offset)
            data = f.read().decode(errors='replace')
        docs = list(map(int, re.findall(r'^ESJSON (\d+)', data, re.M)))
        spans = [list(map(int, fields)) for fields in re.findall(
            r'^LOADED \S+ (\d+) (\d+) (\d+)', data, re.M)]
        calculations = list(map(int, re.findall(r'^CALC \S+ (\d+) true', data, re.M)))
        busy = len(re.findall(r'^BUSY ', data, re.M))
        print('COST', label, 'cpu_ms', round(used), 'hwm_kib', hwm(proc),
              'es_get', reads, 'json_bytes', sum(docs), 'decodes', len(spans), 'busy', busy)
        save('cost', label=label, cpu_ms=used, rss_before=rss, rss_peak=peak[0], hwm_kib=hwm(proc),
             es_get=reads, json_docs=len(docs), json_bytes=sum(docs), loads=spans, calculations=calculations, busy=busy)
        if label.startswith(('medium0-', 'large-')) and not label.endswith('-warm'):
            assert reads == len(docs) == sum(1+(n+1048575)//1048576 for n, _, _ in spans)
            if '-different-' not in label:
                assert len(spans) == 20, (label, len(spans))
            if label == 'medium0-different-2':
                assert len(spans) == 40, (label, len(spans))


def queries(work, jobs):
    # Restart between fixture sizes to separate high water marks.
    with ThreadPoolExecutor(max_workers=8) as pool:
        for name in ('small', 'simple', 'medium0', 'large'):
            first = jobs[name]
            with server(work, name) as (proc, log):
                variants = [('metrics',1), ('profile',1), ('both',1), ('40ms',1)]
                if name == 'medium0':
                    variants += [(case,n) for n in (2,4) for case in ('same','different')]
                for case, pages in variants:
                    label = f'{name}-{case}-{pages}'
                    panels = [case] if case in ROUTES else list(ROUTES)
                    group = [jobs['medium'+str(i)] if case=='different' else first for i in range(pages)]
                    for warmup in (True, False):
                        rounds = 2 if warmup else 20
                        with monitor(proc, log, label+('-warm' if warmup else '')):
                            for trial in range(rounds):
                                start = WALL+2000+trial if case=='40ms' else WALL
                                end = start+40 if case=='40ms' else WALL+10000
                                gate = threading.Barrier(pages * len(panels) + 1)
                                requests = [pool.submit(rpc, job, panel, start, end, gate)
                                            for job in group for panel in panels]
                                gate.wait(timeout=15)
                                results = [f.result() for f in requests]
                                if pages <= 2 or case == 'same':
                                    assert all(r['code']==200 for r in results), results
                                if not warmup:
                                    save('query', label=label, trial=trial, responses=results)
                                time.sleep(.055)


def paired(work, jobs):
    # Use identical bytes, host and index for both binaries, reversing order
    # on the second pass. Neither binary includes the timing hooks.
    with ThreadPoolExecutor(max_workers=2) as pool:
        for name in ('medium0', 'large'):
            job = jobs[name]
            for num, version in enumerate(('baseline', 'shared', 'shared', 'baseline')):
                key = f'pair-{name}-{num}-{version}'
                with server(work, key, 'api-' + version) as (proc, log):
                    for width in (10000, 40):
                        label = f'{key}-{width}'
                        for trial in range(-1, 5):
                            start = WALL if width == 10000 else WALL+2000+max(trial, 0)
                            if trial == 0:
                                before = stats(v.RECORDINGS)['get']['total']
                                cpu = cpu_ms(proc)
                            barrier = threading.Barrier(3)
                            requests = [pool.submit(rpc, job, panel, start, start+width, barrier)
                                        for panel in ROUTES]
                            begin = CLOCK()
                            barrier.wait(timeout=15)
                            results = [r.result() for r in requests]
                            elapsed = 1000*(CLOCK()-begin)
                            assert all(r['code'] == 200 for r in results), results
                            if trial >= 0:
                                save('paired', label=label, name=name, version=version, width=width,
                                     trial=trial, responses=results, ms=elapsed)
                            time.sleep(.055)
                        cpu_used = cpu_ms(proc)-cpu
                        gets = stats(v.RECORDINGS)['get']['total']-before
                        expected_gets = 5*(1+(job['size']+1048575)//1048576)
                        if version == 'baseline':
                            expected_gets *= 2
                        save('usage', label=label, name=name, version=version, width=width,
                             es_get=gets, cpu_ms=cpu_used, hwm_kib=hwm(proc))
                        print('PAIRED', label, 'ES_GET', gets, 'CPU_MS', cpu_used, 'HWM_KIB', hwm(proc))
                        assert gets == expected_gets, (label, gets, expected_gets)


def main(kind):
    OUTPUT.mkdir(exist_ok=True)
    save('machine', cpus=os.cpu_count(), memory=psutil.virtual_memory().total)
    mapping = json.loads(Path('docs/configuration/fine-grained-recordings.json').read_text())
    settings = {'number_of_shards': 1, 'number_of_replicas': 0}
    mapping['settings'] = settings
    v.http(v.ES+v.RECORDINGS, 'PUT', mapping)
    try:
        v.http(v.ES+v.MAIN, 'PUT', {'settings': settings})
        try:
            with tempfile.TemporaryDirectory() as tmp:
                work = Path(tmp)
                v.configure(work)
                if kind == 'paired':
                    paired(work, prepare(work))
                elif kind == 'queries':
                    queries(work, prepare(work))
                elif kind == 'cancel':
                    from cancel_resources import test
                    test(work, prepare(work))
                else:
                    from browser_resources import browser
                    browser(work, prepare(work))
        finally:
            v.http(v.ES+v.MAIN, 'DELETE')
    finally:
        v.http(v.ES+v.RECORDINGS, 'DELETE')


if __name__ == '__main__':
    main(sys.argv[1])
