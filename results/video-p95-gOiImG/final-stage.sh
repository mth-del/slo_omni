#!/usr/bin/env bash
set -euo pipefail
cd /root/mingtinghai/code/slo_omni
R=$(dirname "$0")
for i in $(seq 1 1400); do
    test ! -s "$R/after.json" || break
    sleep 2
done
test -s "$R/after.json"
python3 scripts/routing/compare_video_calibration.py "$R" > "$R/verified-summary.log"
for replica in I0 I1 V0 V1; do touch "$R/$replica/stop"; done
python3 - "$R" <<'PY'
from pathlib import Path
import json,sys
root=Path(sys.argv[1])
profile=json.loads(Path('scheduler/profiles.json').read_text())['T2VA']
calibrated=profile['warm_video_profile']['p95_ms']
assert calibrated==json.loads((root/'calibration.json').read_text())['calibrated_ms']
budget=round(calibrated*1.25)
for path, old, new in [
    ('scripts/smoke.py','("T2VA",72000,"urgent")',f'("T2VA",{budget},"urgent")'),
    ('scripts/test_mixed_requests.py','"normal", 76000, "video"',f'"normal", {budget}, "video"')
]:
    p=Path(path)
    assert old in p.read_text(),path
    p.write_text(p.read_text().replace(old,new,1))
PY
docker compose -f compose.yaml -f compose.routing.yaml up -d --no-deps --wait scheduler </dev/null
python3 scripts/smoke.py
python3 scripts/test_mixed_requests.py --check-redis
docker compose exec -T scheduler python - <<'PY'
import json
from policy import normalize
def estimate(kind, params=None, refs=None):
    return normalize(dict(task_type=kind,parameters=params or {},input_refs=refs or [],slo_ms=300000),"standard",0)
sample=estimate("T2VA")
assert 0<sample["estimated_runtime_ms"]<60000
assert "P95" in sample["estimate_source"]
for params in ({"num_frames":49},{"fps":12},{"audio":True},{"steps":13},{"width":512}):
    assert estimate("T2VA",params)["estimate_source"]=="bootstrap estimate"
assert estimate("T2VA",refs=["example.png"])["estimate_source"]=="bootstrap estimate"
assert estimate("FL2VA")["estimated_runtime_ms"]==80000
assert estimate("Ref2VA")["estimated_runtime_ms"]==100000
print("Verified deployed warm T2VA estimate:",sample["estimated_runtime_ms"])
PY
touch "$R/online-verified"
