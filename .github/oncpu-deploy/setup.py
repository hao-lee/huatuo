#!/usr/bin/env python3
# Copyright 2026 The HuaTuo Authors.
# SPDX-License-Identifier: Apache-2.0
"""Populate shipped config templates on an isolated Actions runner."""
import json
import os
from pathlib import Path
import re
import secrets
import tomllib

root = Path("build/docker")
# Fill the deployed configuration only after the image has been built.
tokens = {key: secrets.token_hex(24) for key in ["node", "summary", "owner", "other", "grafana"]}
for value in tokens.values():
    print("::add-mask::" + value)
for service in ["bamai", "apiserver"]:
    path = Path(f"huatuo-{service}.conf")
    text = path.read_text()
    text = text.replace('BearerToken = "REPLACE_WITH_RANDOM_HEX"', 'BearerToken = "' + tokens["node"] + '"', 1)
    section = "[Storage.Elasticsearch]" if service == "bamai" else "[Elasticsearch]"
    before, rest = text.split(section, 1)
    storage, tail = rest.split("\n\n", 1)
    storage, changes = re.subn(r'(?m)^(\s*)# (Address|Index|Username|Password|FineGrainedRecordingIndex) =', r'\1\2 =', storage)
    assert changes == 5, storage
    text = before + section + storage.replace("REPLACE_WITH_PASSWORD", os.environ["ELASTIC_PASSWORD"]) + "\n\n" + tail
    if service == "apiserver":
        text = text.replace('# DashboardBaseURL = "http://localhost:8006/d"', 'DashboardBaseURL = "http://127.0.0.1:3000/d"')
        text = text.replace('# StatusPollIntervalSeconds = 5', 'StatusPollIntervalSeconds = 1')
        for user in ["summary", "owner", "other"]:
            text += f'\n[[Auth.Users]]\nID = "{user}"\nBearerToken = "{tokens[user]}"\n'
            if user == "summary":
                text += 'Admin = true\n'
            else:
                rights = ["/v1/profiling", "/v1/profiling/**"]
                if user == "owner":
                    rights.append("GET /v1/grafana/profiling/options")
                text += 'Permissions = ' + json.dumps(rights) + '\n'
    config = tomllib.loads(text)
    es = (config["Storage"] if service == "bamai" else config)["Elasticsearch"]
    print("Configured", service, es["Address"], es["Index"], es["FineGrainedRecordingIndex"])
    path.write_text(text)

source = root / "grafana/datasources/pyroscope.yaml"
text = source.read_text()
prefix, options = text.split("  - name: huatuo-profile-options")
assert prefix.count("REPLACE_WITH_RANDOM_HEX") == 2 and options.count("REPLACE_WITH_RANDOM_HEX") == 1
source.write_text(prefix.replace("REPLACE_WITH_RANDOM_HEX", tokens["summary"]) + "  - name: huatuo-profile-options" +
                  options.replace("REPLACE_WITH_RANDOM_HEX", tokens["owner"]))

with open(os.environ["GITHUB_ENV"], "a") as output:
    for name, user in [("HUATUO_RECORDING_TOKEN", "owner"), ("TEST_OTHER_TOKEN", "other"), ("GF_SECURITY_ADMIN_PASSWORD", "grafana")]:
        print(f"{name}={tokens[user]}", file=output)
