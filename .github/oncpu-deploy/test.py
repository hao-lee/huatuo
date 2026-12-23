#!/usr/bin/env python3
# Copyright 2026 The HuaTuo Authors.
# SPDX-License-Identifier: Apache-2.0
"""Follow a published recording through restarts of only the API server."""
import base64
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import urllib.request
from urllib.parse import parse_qs, urlencode, urlparse

from playwright.sync_api import sync_playwright
import verify_platform as v

v.ES = "http://127.0.0.1:9200/"
v.RECORDINGS = "huatuo_fine_grained_recordings"
v.GRAFANA = "http://127.0.0.1:3000"
api = "huatuo-apiserver"
agent = "huatuo-bamai"
evidence = Path(os.environ["HUATUO_BROWSER_EVIDENCE"])
compose = ["docker", "compose", "--project-directory", "build/docker", "-f", "build/docker/docker-compose.yml",
           "-f", str(Path(__file__).with_name("recording.yaml"))]
expect_loss = os.environ["EXPECT_JOB_LOSS"] == "yes"
es_auth = base64.b64encode(("elastic:" + os.environ["ELASTIC_PASSWORD"]).encode()).decode()


def request(url, body, headers, method):
    if url.startswith(v.ES):
        headers["Authorization"] = "Basic " + es_auth
    if url.startswith("http://127.0.0.1:12740/") and "Authorization" in headers:
        assert headers["Authorization"] == "Bearer owner"
        headers["Authorization"] = "Bearer " + os.environ["HUATUO_RECORDING_TOKEN"]
    return urllib.request.Request(url, body, headers, method=method)


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def inspect(name):
    return json.loads(docker("inspect", name))[0]


def read_es(task):
    prefix = v.ES + v.RECORDINGS + "/_doc/" + task + ":native.oncpu:1:"
    publication = v.http(prefix + "published")["_source"]
    payload = bytearray()
    for number in range(publication["block_count"]):
        block = v.http(prefix + "block:" + str(number))["_source"]
        assert block["task_id"] == task and block["block_no"] == number
        payload.extend(base64.b64decode(block["payload"], validate=True))
    assert publication["task_id"] == task
    assert len(payload) == publication["total_bytes"] > 0
    assert hashlib.sha256(payload).hexdigest() == publication["sha256"]
    return publication, bytes(payload)


def browser_view(browser, stage, view, url, bounds, selector, missing):
    # Each URL gets its own Grafana session with no browser state from the preceding check.
    page = browser.new_page(viewport={"width": 1500, "height": 1050})
    page.set_default_timeout(25000)
    r = page.request.post(v.GRAFANA + "/login", data={"user": "admin", "password": os.environ["GF_SECURITY_ADMIN_PASSWORD"]})
    assert r.ok, r.status
    path = evidence / f"{stage}-{view}.png"
    try:
        if missing:
            # The dashboard itself can still return HTTP 200 with no working profile.
            charts = []
            def observe(r):
                if not v.panel_query("huatuo-oncpu-recordings")(r):
                    return
                data = r.json().get("results", {}).get("A", {})
                charts.append({"status": r.status, "frames": len(data.get("frames") or [])})
            page.on("response", observe)
            assert page.goto(url).ok
            page.get_by_text("Profile type", exact=True).first.wait_for()
            page.wait_for_timeout(4000)
            assert not any(c["frames"] for c in charts), charts
            page.screenshot(path=path)
            return {"chart_requests": charts, "visible": False}
        def matches(kind):
            check = v.panel_query("huatuo-oncpu-recordings", kind)
            return lambda r: check(r) and r.request.post_data_json["queries"][0].get("labelSelector") == selector
        with page.expect_response(matches("profile")) as fg, page.expect_response(matches("metrics")) as ts:
            assert page.goto(url).ok
        for resp in (fg.value, ts.value):
            assert resp.ok, resp.status
            params = resp.request.post_data_json
            assert [int(params["from"]), int(params["to"])] == bounds, (params["from"], params["to"], bounds)
        graph = fg.value.json()["results"]["A"]["frames"][0]["data"]["values"]
        points = ts.value.json()["results"]["A"]["frames"][0]["data"]["values"]
        req = v.Query(profile=v.PROFILE, selector=selector, start=bounds[0], end=bounds[1])
        weight = v.Reply.FromString(v.api(v.RPC + "SelectMergeStacktraces", "POST", req.SerializeToString())).graph.total
        assert 0 < weight == graph[1][0] == sum(graph[2]) == sum(points[1]), (weight, graph[1][0], sum(points[1]))
        page.locator('[data-griditem-key="grid-item-2"] .u-over').first.wait_for()
        page.get_by_text("OnCPU · Recording", exact=True).first.wait_for()
        page.get_by_role("button", name="Filter comm", exact=True).wait_for()
        page.wait_for_timeout(600)
        page.screenshot(path=path)
        return {"graph_ns": graph[1][0], "trend_ns": sum(points[1]), "api_ns": weight, "visible": True}
    except Exception:
        page.screenshot(path=path)
        raise
    finally:
        page.close()


v.Request = request
v.wait_ready(v.API, "owner")
v.wait_ready("http://127.0.0.1:19704/readyz", status=204)
assert not v.api("")["data"]["items"]
assert v.http(v.ES + v.RECORDINGS + "/_count")["count"] == 0
image = docker("image", "inspect", "huatuo/huatuo-bamai:latest", "-f", "{{.Id}}")
assert inspect(agent)["Image"] == inspect(api)["Image"] == image
with v.process("yes"):
    job = v.job(host="127.0.0.1")
task = job["request_id"]
link = job["result_url"]
params = parse_qs(urlparse(link).query)
assert params["var-task_id"] == [task] and params["var-type"] == ["native.oncpu"]
assert params["var-hostname"] == [docker("exec", agent, "hostname")]
assert params["var-region"] == ["pre-test"]
start, end = (int(params[k][0]) for k in ("from", "to"))
assert end - start > 3000
selection = [start + 1000, start + 2000]
selected_link = link.split("?")[0] + "?" + urlencode({**{k: x[0] for k, x in params.items()}, "from": selection[0],
    "to": selection[1], "var-sample_filters": ',comm="yes"', "var-filter_task": task})
bare = link.split("?")[0] + "?" + urlencode({"from": start, "to": end})
options = "http://127.0.0.1:12740/v1/grafana/profiling/options?" + urlencode({
    "from": start, "to": end, "field": "id", "region": "pre-test", "hostname": params["var-hostname"][0],
    "scope": "host", "type": "native.oncpu"})
task_path = "/" + task
download = task_path + "/results/recording"
original = v.api(download)
publication, raw = read_es(task)
assert original == raw
print("Original", link, publication)
v.http(v.ES + v.RECORDINGS + "/_refresh", "POST")
docker("stop", "-t", "45", agent)
unchanged = {s: inspect(s)["Id"] for s in ("grafana", "elasticsearch", agent)}
result = dict(revision=os.environ["REVISION"], image=image, task=task, link=link, selection=selection,
              selected_link=selected_link, publication=publication, fixed_containers=unchanged, stages={})
original_api = inspect(api)
previous_start = None
with sync_playwright() as p:
    browser = p.chromium.launch(executable_path=shutil.which("google-chrome"))
    for stage in ("offline", "restart", "recreate"):
        if stage == "restart":
            subprocess.run(compose + ["restart", api], check=True)
        if stage == "recreate":
            subprocess.run(compose + ["up", "-d", "--no-deps", "--force-recreate", api], check=True)
        v.wait_ready("http://127.0.0.1:12740/readyz", status=204)
        v.wait_ready(v.API, "owner")
        state = inspect(api)
        assert state["Image"] == image and state["State"]["StartedAt"] != previous_start
        previous_start = state["State"]["StartedAt"]
        assert (state["Id"] != original_api["Id"]) == (stage == "recreate")
        assert unchanged == {s: inspect(s)["Id"] for s in unchanged}
        assert not inspect(agent)["State"]["Running"]
        mounts = {m["Destination"]: m["Name"] for m in state["Mounts"] if m["Type"] == "volume"}
        assert bool(mounts) == (not expect_loss), mounts
        config_dir = state["Config"]["WorkingDir"] + "/conf"
        config_path = config_dir + "/huatuo-apiserver.conf"
        config_mount = next(m for m in state["Mounts"] if m["Destination"] == config_path)
        assert config_mount["Type"] == "bind" and Path(config_mount["Source"]).samefile("huatuo-apiserver.conf")
        docker("exec", api, "test", "-s", config_dir + "/jobs.db")
        if not expect_loss:
            assert list(mounts) == [config_dir]
            # Inspect the volume without the bind mount layered on top. The host
            # config and the image's other service templates do not belong here.
            docker("run", "--rm", "--network=none", "--mount",
                   "type=volume,source=" + mounts[config_dir] + ",target=/state,readonly", image,
                   "sh", "-ec", "test -s /state/jobs.db && test ! -s /state/huatuo-apiserver.conf && test ! -e /state/huatuo-bamai.conf")
            print("Verified SQLite volume and separate host config", config_dir)
        assert read_es(task) == (publication, original)
        ids = [item["request_id"] for item in v.api("")["data"]["items"]]
        choices = [item["value"] for item in v.http(options, token="owner")]
        missing = stage == "recreate" and expect_loss
        print(stage, state["Id"], previous_start, "volumes", mounts, "ES verified", publication["sha256"], "jobs", ids, "choices", choices)
        assert ids == choices == ([] if missing else [task])
        code = 404 if missing else 200
        details = v.api(task_path, status=code)
        payload = v.api(download, status=code)
        if missing:
            print("Missing Job and download", code, details)
            v.api(download + f"/flamegraph?time_basis=unix_ms&start={start}&end={end}", status=404)
        else:
            assert details["data"]["result_url"] == link and original == payload
        entry = dict(container=state["Id"], started=previous_start, volumes=mounts, jobs=ids, options=choices,
                     es_digest=publication["sha256"], job_http=code, download_http=code, views={})
        result["stages"][stage] = entry
        for view, url, bounds, label in (("picker", bare, [start, end], ""), ("link", link, [start, end], ""),
                                         ("selected", selected_link, selection, ',comm="yes"')):
            print(stage, view, url)
            selector = '{id="' + task + '"' + label + '}'
            data = browser_view(browser, stage, view, url, bounds, selector, missing)
            print(stage, view, data)
            entry["views"][view] = data
            (evidence / "checks.json").write_text(json.dumps(result, indent=2) + "\n")
        if not missing:
            assert entry["views"] == result["stages"]["offline"]["views"]
            assert entry["views"]["picker"] == entry["views"]["link"]
            assert entry["views"]["selected"]["graph_ns"] < entry["views"]["link"]["graph_ns"]
            assert entry["volumes"] == result["stages"]["offline"]["volumes"]
    browser.close()
print("Reproduced missing Jobs with intact ES" if expect_loss else "All original links, downloads and chart totals survived replacement")
