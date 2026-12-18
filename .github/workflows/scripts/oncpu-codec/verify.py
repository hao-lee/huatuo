import json, csv, subprocess, io, sys
from collections import Counter
from pathlib import Path
from perfetto.protos.perfetto.trace import perfetto_trace_pb2 as p
sql = """
WITH RECURSIVE paths(id, path) AS (
    SELECT c.id, COALESCE(f.type, 'unknown') || ':' || f.name
    FROM stack_profile_callsite c JOIN stack_profile_frame f ON f.id=c.frame_id
    WHERE c.parent_id IS NULL
    UNION ALL
    SELECT c.id, parent.path || ' > ' || COALESCE(f.type, 'unknown') || ':' || f.name
    FROM paths parent JOIN stack_profile_callsite c ON c.parent_id=parent.id
    JOIN stack_profile_frame f ON f.id=c.frame_id
)
SELECT s.ts,cpu.cpu,t.tid,pr.pid,paths.path,CAST(w.value AS INT),CAST(n.value AS INT),t.name
FROM stack_sample s
JOIN stack_sample_execution_context x ON x.id=s.execution_context_id
JOIN cpu ON cpu.ucpu=x.ucpu
JOIN stack_sample_task_context task ON task.id=s.task_context_id
JOIN thread t ON t.utid=task.utid
JOIN process pr ON pr.upid=task.upid
JOIN paths ON paths.id=s.callsite_id
JOIN stack_sample_counter w ON w.stack_sample_id=s.id
JOIN stack_sample_counter_track k ON k.id=w.track_id AND k.is_timebase
JOIN stack_sample_counter n ON n.stack_sample_id=s.id
JOIN stack_sample_counter_track ck ON ck.id=n.track_id AND NOT ck.is_timebase
"""
for name in ('phases','syscalls','missing'):
 path=Path(name+'.pftrace')
 packets=p.Trace.FromString(path.read_bytes()).packet
 snaps=[pkt.clock_snapshot for pkt in packets if pkt.HasField('clock_snapshot')]
 assert len(snaps)==6
 for i,s in enumerate(snaps):
  ts=900000000+i*1000000000
  assert s.primary_trace_clock==11 and {c.clock_id:c.timestamp for c in s.clocks}=={11:ts,3:ts,1:1735732800000000000+ts}
 attrs={a.key:a for a in packets[-1].trace_attributes.attribute}
 assert attrs['huatuo.reported_lost_samples'].string_value=='7'
 def query(q):
  result=subprocess.check_output([sys.argv[1],'query','--quiet','--format','csv',str(path),q],text=True)
  return list(csv.reader(io.StringIO(result)))[1:]
 got=query(sql)
 if name=='missing':
  assert len(got)==1 and got[0][4]=='unknown:[stack unavailable]' and got[0][5:7]==['10101010','1'],got
 else:
  obj=json.loads(Path(name+'.json').read_bytes())
  def frame(idx):
   f=obj['frames'][idx-1]
   return ('native:' if f['kind']==1 else 'kernel:')+f['name']
  expected=Counter((str(h['ns']),str(h['cpu']),'43','42',' > '.join(map(frame,obj['stacks'][h['stack']-1])),'10101010','1','worker') for h in obj['hits'])
  actual=Counter(map(tuple,got))
  assert actual==expected,(len(got),list((actual-expected).items())[:1],list((expected-actual).items())[:1])
 print("Trace Processor",name,len(got),"matched",flush=True)
 errors=query("select name,value from stats where severity='error' and value>0")
 assert not errors,errors
