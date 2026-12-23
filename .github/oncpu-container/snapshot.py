# Copyright 2026 The HuaTuo Authors.
# SPDX-License-Identifier: Apache-2.0
"""Measure live workers on the node without using Profiler labels."""
import json
from pathlib import Path
import subprocess
import time

pod = json.loads(subprocess.check_output(["kubectl", "get", "pod", "oncpu-pair", "-o", "json"]))
containers = {}
for status in pod["status"]["containerStatuses"]:
    assert status["ready"] and status["restartCount"] == 0, status
    cid = status["containerID"].split("://")[1]
    assert len(cid) == 64
    containers[status["name"]] = {"id": cid, "tasks": {}}

assert set(containers) == {"a", "b"} and containers["a"]["id"] != containers["b"]["id"]
for proc in Path("/proc").glob("[0-9]*"):
    try:
        cgroups = (proc / "cgroup").read_text()
    except (FileNotFoundError, ProcessLookupError):
        continue
    for container in containers.values():
        if container["id"] not in cgroups:
            continue
        for thread in (proc / "task").iterdir():
            stat = (thread / "stat").read_text().rsplit(")", 1)[1].split()
            container["tasks"][thread.name] = {
                "pid": int(proc.name), "comm": (thread / "comm").read_text().strip(),
                "birth": int(stat[19]), "ticks": int(stat[11]) + int(stat[12]),
            }
for name, container in containers.items():
    assert container["tasks"], (name, container)
assert any(t["comm"] == "label-hash" for t in containers["b"]["tasks"].values())
print(json.dumps({"uid":pod["metadata"]["uid"],"ts":time.monotonic_ns(),"containers":containers}))
