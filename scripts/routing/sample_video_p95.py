"""Sample identically configured prewarmed Wan workers, one request per replica at a time."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import math
from pathlib import Path
from statistics import median
import time

import imageio.v2 as imageio


def run_replica(root, replica, rounds, first_seed):
    folder = root / replica
    samples = []
    for i in range(rounds):
        seed = first_seed + i
        tid = f"calibration-{replica}-{seed}"
        target = root / "samples" / tid
        job = dict(id=tid, prompt="A red sailboat on a clear blue lake", size=640,
                   frames=25, steps=12, seed=seed, interruptible=False,
                   out=str(target), checkpoint=str(target / "checkpoint"))
        if target.exists() or (folder / "job.json").exists():
            raise RuntimeError(f"worker or output already in use: {tid}")
        temp = folder / "calibration.tmp"
        temp.write_text(json.dumps(job))
        temp.replace(folder / "job.json")
        until = time.monotonic() + 180
        while time.monotonic() < until:
            reply = folder / "reply.json"
            if reply.exists():
                result = json.loads(reply.read_text())
                if result["id"] == tid:
                    break
            time.sleep(0.05)
        else:
            raise RuntimeError(f"worker timeout for {tid}")
        if result["status"] != "done":
            raise RuntimeError(result)
        with imageio.get_reader(result["media"], "ffmpeg") as reader:
            assert reader.count_frames() == 25 and reader.get_data(0).shape[:2] == (640, 640)
        result.update(seed=seed, replica=replica, elapsed_ms=(result["end"]-result["start"])*1000)
        if result["elapsed_ms"] <= 0:
            raise RuntimeError(result)
        (target / "timing.json").write_text(json.dumps(result, indent=2))
        samples.append(result)
        print(f"{tid} {result['elapsed_ms']:.1f} ms", flush=True)
    return samples


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--rounds", type=int, default=10)
    args = parser.parse_args()
    replicas = ["V0", "V1"]
    if args.rounds < 10:
        parser.error("use at least 20 total samples for this P95 comparison")
    for replica in replicas:
        if not (args.root / replica / "ready.json").exists():
            raise RuntimeError(f"{replica} not ready")
    with ThreadPoolExecutor(len(replicas)) as threads:
        futures = [threads.submit(run_replica, args.root, r, args.rounds, 91000 + j*args.rounds)
                   for j, r in enumerate(replicas)]
        samples = [sample for future in futures for sample in future.result()]
    times = sorted(s["elapsed_ms"] for s in samples)
    rank = math.ceil(.95 * len(times))
    report = dict(model="Wan2.2-TI2V-5B-Diffusers", gpu_per_replica=3, width=640, height=640,
                  num_frames=25, steps=12, fps=24, references=0, batch_size=1, warm=True,
                  count=len(times), rank=rank, min_ms=times[0], median_ms=median(times),
                  p95_ms=times[rank-1], calibrated_ms=math.ceil(times[rank-1]), max_ms=times[-1],
                  samples=samples)
    (args.root / "calibration.json").write_text(json.dumps(report, indent=2)+"\n")

if __name__ == "__main__":
    main()
