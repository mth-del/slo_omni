#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
run_dir=$(mktemp -d)
project="slo-routing-test-$$"
export GATEWAY_PORT=0
cp routing/epp/config.yaml "$run_dir/config.yaml"
chmod 755 "$run_dir"
cat > "$run_dir/endpoints.yaml" <<'EOF'
{"endpoints": [{"name": "probe-0", "address": "127.0.0.1", "port": "18311", "labels": {"slo-pool-image": "true", "slo-pool-video": "true", "slo-pool-first-last-video": "true", "slo-pool-reference-video": "true"}}, {"name": "probe-1", "address": "127.0.0.1", "port": "18312", "labels": {"slo-pool-image": "true", "slo-pool-video": "true", "slo-pool-first-last-video": "true", "slo-pool-reference-video": "true"}}]}
EOF
python3 -c 'import json; print(json.dumps(dict.fromkeys(["image","video","first-last-video","reference-video"],"http://llmd:8081/v1/slo/execute")))' > "$run_dir/routes.json"
cat > "$run_dir/test.yaml" <<EOF
services:
  epp:
    volumes:
      - $run_dir:/etc/epp:ro
  dispatcher:
    environment:
      ROUTES_FILE: /test/routes.json
      ENDPOINTS_FILE: /test/endpoints.yaml
    volumes:
      - $run_dir:/test:ro
  scheduler:
    image: slo-omni-scheduler
  probe-a: &probe
    image: \${PYTHON_IMAGE:-python:3.12-slim}
    network_mode: service:llmd
    volumes:
      - ./scripts/routing/probe.py:/probe.py:ro
    command: ["python","/probe.py"]
    environment: {PORT: "18311", PROBE_DELAY: "${PROBE_DELAY:-0}"}
  probe-b:
    <<: *probe
    environment: {PORT: "18312", PROBE_DELAY: "${PROBE_DELAY:-0}"}
EOF
compose=(docker compose -p "$project" -f compose.yaml -f compose.routing.yaml -f "$run_dir/test.yaml")
cleanup() {
    status=$?
    if ((status)); then "${compose[@]}" logs --tail=15 epp llmd dispatcher probe-a probe-b >&2; fi
    "${compose[@]}" down -v >&2
    rm -f "$run_dir"/{config.yaml,endpoints.yaml,routes.json,test.yaml,gpu.yaml}
    rmdir "$run_dir"
}
trap cleanup EXIT
if [[ -n "${GPU_BENCH_DIR:-}" ]]; then
    for replica in I0 I1 V0; do test -f "$GPU_BENCH_DIR/$replica/ready.json"; done
    cat > "$run_dir/gpu.yaml" <<EOF
services:
  probe-a: &gpu
    environment:
      GPU_BENCH_DIR: "$GPU_BENCH_DIR"
    volumes:
      - "$GPU_BENCH_DIR:$GPU_BENCH_DIR"
      - ./scripts/routing/gpu_probe.py:/gpu_probe.py:ro
  probe-b: *gpu
EOF
    compose+=(-f "$run_dir/gpu.yaml")
fi
"${compose[@]}" up -d --no-build --scale dispatcher=2
addr=$("${compose[@]}" port apisix 9080)
for n in {1..30}; do curl -fsS "http://$addr/healthz" >/dev/null 2>&1 && break; sleep 1; done
sleep 2
if [[ -n "${SLOT_REPORT:-}" ]]; then
    python3 scripts/routing/slot_bench.py "http://$addr" "$SLOT_REPORT" "${GPU_BENCH_DIR:+gpu}"
else
    python3 scripts/routing/verify.py "http://$addr"
fi
