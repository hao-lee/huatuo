"""Standalone encoder measurements with production batch boundaries."""
import itertools
import json
import os
import re
import subprocess
import uuid

def size(shape, job_id):
    cmd = ['_output/bin/measure', '-test.run=^TestCapacity$', '-test.v']
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=180,
        env=dict(os.environ, CAPACITY_CI='1', SIZE_ONLY='1', CAPTURE_ID=job_id, SHAPE=' '.join(map(str, shape))))
    assert not result.returncode, result.stdout[-2000:]
    hits, batches, raw, overflow = map(int, re.search('^SIZE (.*)$', result.stdout, re.M)[1].split())
    assert hits == shape[0] * shape[1] * shape[2]
    return dict(shape=shape, hits=hits, batches=batches, raw=raw, overflow_end=overflow)

if __name__ == '__main__':
    shapes = [(cpus,99,10,stacks,depth,order) for cpus,(stacks,depth),order in itertools.product(
              [64,256,512],[(1,8),(128,8),(128,32),(512,32)],['tick','cpu'])]
    shapes += [(64,99,60,1,8,'tick'), (64,99,60,128,8,'tick'), (256,99,30,1,8,'tick'),
        (256,99,30,128,8,'tick'), (512,99,20,1,8,'tick'), (512,99,20,1,8,'cpu'),
        (400,100,25,1,8,'cpu'), (400,100,26,1,8,'cpu'), (256,199,5,128,8,'tick'),
        (512,199,3,1,8,'tick'), (512,199,3,512,32,'tick')]
    with open('measurements/size.jsonl','w') as out:
        for shape in shapes:
            row = size(shape, str(uuid.uuid4()))
            print(row)
            print(json.dumps(row), file=out, flush=True)
