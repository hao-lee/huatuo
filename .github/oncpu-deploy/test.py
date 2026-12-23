#!/usr/bin/env python3
# Copyright 2026 The HuaTuo Authors.
# SPDX-License-Identifier: Apache-2.0
"""Run delivery's existing browser assertions against the released Compose topology."""
import base64
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import urllib.request
from urllib.parse import parse_qs, urlparse
from playwright.sync_api import sync_playwright
import verify_platform as v

v.ES = "http://127.0.0.1:9200/"
v.MAIN = "huatuo_bamai"
v.RECORDINGS = "huatuo_fine_grained_recordings"
v.GRAFANA = "http://127.0.0.1:3000"
names = {"owner": os.environ["HUATUO_RECORDING_TOKEN"], "other": os.environ["TEST_OTHER_TOKEN"]}
es_user = base64.b64encode(("elastic:" + os.environ["ELASTIC_PASSWORD"]).encode()).decode()

# The published Compose stack protects ES. Resolve symbolic test users only
# for HTTP requests to this runner's own apiserver.
def request(url, body, headers, method):
    if url.startswith(v.ES):
        headers["Authorization"] = "Basic " + es_user
    if url.startswith("http://127.0.0.1:12740/") and "Authorization" in headers:
        headers["Authorization"] = "Bearer " + names[headers["Authorization"].removeprefix("Bearer ")]
    return urllib.request.Request(url, body, headers, method=method)

v.Request = request
v.wait_ready(v.API, "owner")
v.wait_ready("http://127.0.0.1:19704/readyz", status=204)
assert not v.api("")["data"]["items"]
assert v.http(v.ES + v.RECORDINGS + "/_count")["count"] == 0
print("Fresh task store and no published or partial recordings")

def image_id(service):
    return subprocess.check_output(["docker", "inspect", "-f", "{{.Image}}", service], text=True).strip()

expected = subprocess.check_output(["docker", "image", "inspect", "huatuo/huatuo-bamai:latest", "-f", "{{.Id}}"], text=True).strip()
assert expected == image_id("huatuo-bamai") == image_id("huatuo-apiserver")
print("Both Huatuo services are running", expected)

with v.process("yes") as worker:
    trace, pause = v.record_with_pause(worker, host="127.0.0.1")
    info = parse_qs(urlparse(trace["result_url"]).query)
    v.NODE = subprocess.check_output(["docker", "exec", "huatuo-bamai", "hostname"],text=True).strip()
    assert info["var-region"] == ["pre-test"] and info["var-hostname"] == [v.NODE], info
    print("New task addressed by IP, capture host", v.NODE, "region", info["var-region"])
    v.verify_recording(trace)
    raw = v.api("/" + trace["request_id"] + "/results/recording")
    digest = hashlib.sha256(raw).hexdigest()
    print("Recording bytes and SHA-256", len(raw), digest)
    summary = v.job(None, host="127.0.0.1")
    offcpu = v.job("summary", mode="offcpu", host="127.0.0.1")
    foreign = v.job(owner="other", host="127.0.0.1")
    for task in [summary, offcpu]:
        windows = v.api("/" + task["request_id"] + "/raw")["data"]["items"]
        assert windows
        print("New summary", task["request_id"], "windows", len(windows))
    summary = v.api("/" + summary["request_id"])["data"]

subprocess.run(["docker", "stop", "-t", "45", "huatuo-bamai"], check=True)
assert subprocess.check_output(["docker", "inspect", "-f", "{{.State.Running}}", "huatuo-bamai"], text=True).strip() == "false"
assert v.api("/" + trace["request_id"] + "/results/recording") == raw
print("Agent offline, original bytes match")
v.http(v.ES + v.MAIN + "/_refresh", "POST")
v.http(v.ES + v.RECORDINGS + "/_refresh", "POST")

with sync_playwright() as p:
    browser = p.chromium.launch(executable_path=shutil.which("google-chrome"))
    page = browser.new_page(viewport={"width":1500, "height":1050})
    try:
        r = page.request.post(v.GRAFANA + "/login", data={"user":"admin","password":os.environ["GF_SECURITY_ADMIN_PASSWORD"]})
        assert r.ok, r.status
        r = page.request.get(v.GRAFANA + "/api/datasources")
        sources = {s["uid"] for s in r.json()}
        print("Provisioned sources", sorted(sources))
        assert {"huatuo-apiserver-pyroscope", "huatuo-profile-options", "huatuo-oncpu-recordings", "huatuo-bamai-es"} <= sources
        assert page.request.get(v.GRAFANA + "/api/dashboards/uid/continuous-profiling").ok
        def log_query(response):
            if "/api/ds/query" not in response.url:
                return
            if not response.ok:
                print("Grafana returned", response.status, response.text()[:450])
        page.on("response", log_query)
        v.verify_discovery(page, trace, offcpu, foreign)
        v.verify_summary(page, summary)
        with v.blocked(v.MAIN, "read"):
            v.check_access(trace)
            v.verify_browser(page, trace, foreign, pause)
    except Exception:
        print("Dashboard", page.url)
        page.screenshot(path=Path(os.environ["HUATUO_BROWSER_EVIDENCE"])/"failure.png")
        raise
    finally:
        browser.close()
print("PASS Compose deployment from clean storage")
