# Copyright 2026 The HuaTuo Authors.
# SPDX-License-Identifier: Apache-2.0
"""Check slot reuse after two genuine local clients disconnect mid-read."""

import http.client
import threading
import time

import verify_platform as v
from resources import CLOCK, WALL, ROUTES, monitor, rpc, save, server


def pair(job):
    clients = []
    for panel, route in ROUTES.items():
        req = v.Query(profile=v.PROFILE, selector='{id="' + job['id'] + '"}', start=WALL, end=WALL+10000)
        if panel == 'metrics':
            req.step = .01
        client = http.client.HTTPConnection('127.0.0.1', 12740, timeout=36)
        client.request('POST', '/v1/profiling'+v.RPC+route, req.SerializeToString(),
                       {'Authorization':'Bearer owner', 'Content-Type':'application/proto'})
        clients.append(client)
    return clients


def test(work, jobs):
    with server(work,'cancel') as (proc, log):
        for close in [False, True]:
            for trial in range(10):
                with monitor(proc,log,f'cancel-{close}-{trial}'):
                    clients = pair(jobs['large'])
                    time.sleep(.08)
                    if close:
                        for c in clients:
                            c.close()
                    start = CLOCK()
                    rejects = 0
                    while True:
                        result = rpc(jobs['small'],'metrics',WALL,WALL+40,threading.Barrier(1))
                        if result['code'] == 200:
                            break
                        assert result['code'] == 503 and CLOCK()-start < 35, result
                        rejects += 1
                        time.sleep(.025)
                    delay = (CLOCK()-start)*1000
                    if not close:
                        for c in clients:
                            response = c.getresponse()
                            response.read()
                            assert response.status == 200
                            c.close()
                    print('SLOT', close, trial, rejects, round(delay,2))
                    save('slot', close=close, trial=trial, rejects=rejects, ms=delay)
                    time.sleep(.3)
