#!/usr/bin/env bash
set -euo pipefail
cd /root/mingtinghai/code/slo_omni
R=$(dirname "$0")
for i in $(seq 1 1600); do
    test ! -s "$R/before.json" || break
    sleep 2
done
test -s "$R/before.json"
python3 - "$R" <<'PY'
import json,sys
from pathlib import Path
r=Path(sys.argv[1]); samples=json.loads((r/'calibration.json').read_text())
baseline=json.loads((r/'before.json').read_text())
assert all(t['record'].get('state') in {'completed','failed','expired'} for t in baseline['tasks'] if t['http']==202)
assert {row['record']['estimated_runtime_ms'] for row in baseline['tasks'] if row['kind']=='T2VA' and row['http']==202}=={60000}
assert samples['count']==20 and samples['rank']==19
p=Path('scheduler/profiles.json')
spec=json.loads(p.read_text())
spec['T2VA']['warm_video_profile']={
    'dimensions':dict(width=640,height=640,num_frames=25,steps=12),
    'p95_ms':samples['calibrated_ms'],
    'source':f"Wan2.2-TI2V-5B-Diffusers, A800x3 warm video-only P95, n=20 ({r.name})",
    'evidence':str((r/'calibration.json').relative_to(Path.cwd())),
}
tmp=p.with_suffix('.pending'); tmp.write_text(json.dumps(spec,indent=2)+'\n'); tmp.replace(p)
PY
docker compose -f compose.yaml -f compose.routing.yaml build scheduler
GPU_BENCH_DIR="$R" SLOT_REPORT="$R/after.json" bash scripts/test_llmd.sh
