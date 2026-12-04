import json
import math
from pathlib import Path

PROFILES = json.loads(Path(__file__).with_name("profiles.json").read_text())
WEIGHTS = {"interactive": 4, "standard": 2, "batch": 1}
PRIORITIES = {"high": "interactive", "normal": "standard", "low": "batch", **{k: k for k in WEIGHTS}}

class Problem(Exception):
    def __init__(self, status, reason):
        self.status = status
        self.reason = reason

def integer(value, name, low, high):
    if type(value) is not int or not low <= value <= high:
        raise Problem(422, "invalid_" + name)
    return value

def normalize(body, max_class, ingress):
    kind = body.get("task_type")
    if not isinstance(kind, str) or kind not in PROFILES:
        raise Problem(422, "unsupported_task_type")
    p = PROFILES[kind]
    model = body.get("model", p["model"])
    if model != p["model"]:
        raise Problem(422, "unsupported_model")
    params = body.get("parameters", {})
    if not isinstance(params, dict):
        raise Problem(422, "invalid_parameters")
    dims = {}
    for key, default, limit in [("width", p["width"], 4096), ("height", p["height"], 4096),
                                ("steps", p["steps"], 200), ("num_frames", p["frames"], 1 if kind == "T2I" else 512)]:
        dims[key] = integer(params.get(key, default), key, 1, limit)
    refs = body.get("input_refs", [])
    if not isinstance(refs, list) or len(refs) > 32 or not all(isinstance(x, str) for x in refs):
        raise Problem(422, "invalid_input_refs")
    volume = dims["width"] * dims["height"] * dims["num_frames"] / (p["width"] * p["height"] * p["frames"])
    if not 0.0625 <= volume <= 8:
        raise Problem(422, "outside_profile_range")
    scale = max(1, volume) * max(1, dims["steps"] / p["steps"]) * (1 + 0.05 * len(refs))
    runtime = math.ceil(p["ms"] * scale)
    source = p["source"]
    # Only the reference workload has measured warm-worker timings. Additional
    # conditioning or execution parameters fall back to the general estimate.
    measured = p.get("warm_video_profile")
    if (measured and not refs and dims == measured["dimensions"]
            and params.get("fps", 24) == 24
            and params.keys() <= {"width", "height", "num_frames", "steps", "fps", "prompt", "seed"}):
        runtime = measured["p95_ms"]
        source = measured["source"]

    priority = body.get("priority", "normal")
    if not isinstance(priority, str) or priority not in PRIORITIES:
        raise Problem(422, "invalid_priority")
    service = min([PRIORITIES[priority], max_class], key=WEIGHTS.get)
    budget = integer(body.get("slo_ms", runtime * 3), "slo_ms", 1, 86400000)
    margin = max(100, math.ceil(runtime * 0.1))
    return dict(task_type=kind, model=model, execution_pool=p["pool"], service_class=service,
                estimated_runtime_ms=runtime, estimated_group_memory_mib=math.ceil(p["mib"] * max(1, volume)),
                estimate_source=source, execution_profile=p["gpu"], ingress_time_ms=ingress,
                approved_slo_ms=budget, deadline_ms=ingress + budget, safety_margin_ms=margin,
                latest_start_ms=ingress + budget - runtime - margin)

