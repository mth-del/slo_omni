#!/usr/bin/env bash
# A800 benchmark: 2 warmed Z-Image replicas and one three-card Wan replica.
set -euo pipefail
cd "$(dirname "$0")/.."
bench=${RESIDENT_BENCH:-/root/mingtinghai/code/sglang-ab/deadline-bench}
python=${BENCH_PYTHON:-/root/mingtinghai/envs/sglang-0.5.10/bin/python}
test -x "$python"; test -f "$bench/resident_worker.py"
for index in 0 1 2 3 4; do
    free=$(nvidia-smi -i "$index" --query-gpu=memory.free --format=csv,noheader,nounits)
    ((free>=39000)) || { echo "GPU $index has only $free MiB free" >&2; exit 1; }
done
mkdir -p results
export GPU_BENCH_DIR=$(mktemp -d "$PWD/results/gpu-slots-XXXXXX")
export SLOT_REPORT="$GPU_BENCH_DIR/gpu.json"
echo "$GPU_BENCH_DIR"
pids=()
stop_workers() {
    for name in I0 I1 V0; do [[ ! -d "$GPU_BENCH_DIR/$name" ]] || touch "$GPU_BENCH_DIR/$name/stop"; done
    for ((i=0;i<25;i++)); do
        jobs -pr | read -r _ || break
        sleep 1
    done
    for pid in "${pids[@]}"; do kill -TERM -- "-$pid" 2>/dev/null || true; done
}
trap stop_workers EXIT
for pair in I0:0 I1:1 V0:2,3,4; do
    name=${pair%:*}; folder=$GPU_BENCH_DIR/$name; mkdir "$folder"
    setsid env CUDA_VISIBLE_DEVICES="${pair#*:}" CUDA_DEVICE_ORDER=PCI_BUS_ID PYTHONPATH="$bench" \
        DEADLINE_CONTROL="$folder/control.json" HF_HUB_OFFLINE=1 MTH_TRITON_ROPE=1 MTH_REPLICATE_T5=1 \
        PYTHONNOUSERSITE=1 OMP_NUM_THREADS=4 TOKENIZERS_PARALLELISM=false \
        "$python" -u "$bench/resident_worker.py" >"$folder/worker.log" 2>&1 &
    pids+=("$!")
done
for ((i=0;i<450;i++)); do
    [[ ! -f "$GPU_BENCH_DIR/I0/ready.json" || ! -f "$GPU_BENCH_DIR/I1/ready.json" || ! -f "$GPU_BENCH_DIR/V0/ready.json" ]] || break
    for pid in "${pids[@]}"; do kill -0 "$pid"; done
    sleep 2
done
bash scripts/test_llmd.sh
