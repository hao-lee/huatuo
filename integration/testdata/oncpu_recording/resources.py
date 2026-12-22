#!/usr/bin/env python3
# Copyright 2026 The HuaTuo Authors.
# SPDX-License-Identifier: Apache-2.0
"""CI-only measurements on a disposable runner. See oncpu-load-wait.yml."""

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
    assert len(jobs) == 8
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
        print('COST', label, 'cpu_ms', round(used), 'es_get', reads)
        save('cost', label=label, cpu_ms=used, rss_before=rss, rss_peak=peak[0],
             hwm_kib=hwm(proc), es_get=reads)


def burst(pool, tasks):
    gate = threading.Barrier(2 * len(tasks) + 1)
    requests = [pool.submit(rpc, job, panel, WALL, WALL+10000, gate)
                for job in tasks for panel in ROUTES]
    gate.wait(timeout=15)
    return requests


def queries(work, jobs):
    # Each version reads the same 4 recordings. Alternate the order of runs.
    with ThreadPoolExecutor(max_workers=8) as pool:
        for n, version in enumerate(('baseline', 'wait', 'wait', 'baseline')):
            key = f'{n}-{version}'
            binary = 'api-baseline' if version == 'baseline' else 'huatuo-apiserver'
            with server(work, key, binary) as (proc, log):
                for pages, case in ((2, 'different'), (4, 'same'), (4, 'different')):
                    label = f'{key}-{case}-{pages}'
                    tasks = [jobs['medium'+str(i if case == 'different' else 0)] for i in range(pages)]
                    for warm in (True, False):
                        with monitor(proc, log, label + ('-warm' if warm else '')):
                            for trial in range(1 if warm else 10):
                                replies = [r.result() for r in burst(pool, tasks)]
                                assert all(r['code'] in (200,503) for r in replies), replies
                                if case == 'same' or pages == 2:
                                    assert all(r['code'] == 200 for r in replies), replies
                                if not warm:
                                    save('query', label=label, trial=trial, version=version,
                                         case=case, pages=pages, responses=replies)
                                time.sleep(.055)


def saturation(work, jobs):
    # A short job can outwait a medium recording. Two large ones should keep
    # the slots occupied long enough to exercise the deadline.
    with server(work, 'saturation') as (proc, log), ThreadPoolExecutor(max_workers=6) as pool:
        for size, names in [('medium', ('medium0', 'medium1')), ('large', ('large', 'large2'))]:
            for trial in range(5):
                with monitor(proc, log, f'{size}-{trial}'):
                    blockers = burst(pool, [jobs[name] for name in names])
                    time.sleep(.08)
                    probes = [q.result() for q in burst(pool, [jobs['small']])]
                    replies = [q.result() for q in blockers]
                    assert all(r['code'] == 200 for r in replies), replies
                    assert all(r['code'] in (200,503) for r in probes), probes
                    retry = [q.result() for q in burst(pool, [jobs['small']])]
                    assert all(r['code'] == 200 for r in retry), retry
                    save('probe', size=size, trial=trial, blockers=replies, probes=probes, retry=retry)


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
                if kind == 'queries':
                    queries(work, prepare(work))
                elif kind == 'saturation':
                    saturation(work, prepare(work))
                else:
                    from browser_resources import browser
                    browser(work, prepare(work))
        finally:
            v.http(v.ES+v.MAIN, 'DELETE')
    finally:
        v.http(v.ES+v.RECORDINGS, 'DELETE')


if __name__ == '__main__':
    main(sys.argv[1])
