#!/usr/bin/env bash
# Copyright 2026 The HuaTuo Authors.
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
cd /mnt/host
node=$(kubectl get nodes -o jsonpath='{.items[0].metadata.name}')
kubectl wait node/"$node" --for=condition=Ready --timeout=120s
# A static binary and a pre-loaded image avoid pulls or builds in either worker.
image=$(crictl images -o json | jq -er '[.images[].repoTags[]? | select(contains("/busybox:"))][0]')
cat <<EOF | kubectl create -f -
apiVersion: v1
kind: Pod
metadata:
  name: oncpu-pair
spec:
  nodeName: $node
  hostNetwork: true
  restartPolicy: Never
  terminationGracePeriodSeconds: 1
  containers:
  - name: a
    image: $image
    imagePullPolicy: Never
    command: ["/workload", "--cpu-worker"]
    resources: {requests: {cpu: 100m, memory: 32Mi}, limits: {cpu: "1", memory: 128Mi}}
    volumeMounts: [{name: bin, mountPath: /workload, readOnly: true}]
  - name: b
    image: $image
    imagePullPolicy: Never
    command: ["/workload", "--label-workers"]
    resources: {requests: {cpu: 100m, memory: 32Mi}, limits: {cpu: "1", memory: 128Mi}}
    volumeMounts: [{name: bin, mountPath: /workload, readOnly: true}]
  volumes:
  - name: bin
    hostPath: {path: /mnt/host/_output/bin/workload, type: File}
EOF
kubectl wait --for=condition=Ready pod/oncpu-pair --timeout=60s || { kubectl describe pod oncpu-pair; exit 1; }
kubectl logs oncpu-pair -c a
kubectl logs oncpu-pair -c b
python3 .github/oncpu-container/snapshot.py
source integration/config.sh
write_config_bamai_kubelet 10250 /etc/kubernetes/pki/apiserver-kubelet-client.crt /etc/kubernetes/pki/apiserver-kubelet-client.key >> _output/huatuo-bamai.conf
cd _output
systemd-run --unit=huatuo-ci-agent --working-directory="$PWD" "$PWD/bin/huatuo-bamai" --config-dir "$PWD" --region test --tools-bin-dir "$PWD/bin" --bpf-dir "$PWD/bpf"
