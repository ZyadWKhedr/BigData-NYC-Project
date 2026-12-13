#!/usr/bin/env bash
# =============================================================================
# Hadoop Streaming Runner & Benchmark Script (Person 4 - NYC Yellow Taxi 2024)
#
# Usage:
#   ./mapreduce/run_mapreduce.sh                # runs full suite (combiner compare + scalability)
#   ./mapreduce/run_mapreduce.sh all            # same as above
#   ./mapreduce/run_mapreduce.sh combiner       # 1m no_combiner vs 1m with_combiner
#   ./mapreduce/run_mapreduce.sh scalability    # 1m, 3m, 6m, 12m with_combiner
#   ./mapreduce/run_mapreduce.sh single 1m with_combiner
# =============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
LOG_DIR="$PROJECT_ROOT/logs"
mkdir -p "$LOG_DIR"

export HADOOP_HOME="${HADOOP_HOME:-/home/mamo/hadoop}"
export PATH="$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH"

STREAMING_JAR="$(ls "$HADOOP_HOME"/share/hadoop/tools/lib/hadoop-streaming-*.jar | head -n 1)"
if [[ ! -f "$STREAMING_JAR" ]]; then
    echo "ERROR: hadoop-streaming jar not found under $HADOOP_HOME" >&2
    exit 1
fi

HDFS_IN_BASE="/user/bigdata/nyc_taxi/processed/csv"
HDFS_OUT_BASE="/user/bigdata/nyc_taxi/results/mapreduce"
SUMMARY_CSV="$LOG_DIR/mapreduce_benchmarks.csv"

# Stage MapReduce scripts in a space-free temp dir because Hadoop's
# GenericOptionsParser parses -files paths as Java URIs (rejects spaces in parent dirs).
STAGE_DIR="$(mktemp -d /tmp/nyc_taxi_mr.XXXXXX)"
trap 'rm -rf "$STAGE_DIR"' EXIT
cp "$SCRIPT_DIR/mapper.py" "$SCRIPT_DIR/combiner.py" "$SCRIPT_DIR/reducer.py" "$STAGE_DIR/"
chmod +x "$STAGE_DIR/mapper.py" "$STAGE_DIR/combiner.py" "$STAGE_DIR/reducer.py"

init_summary_csv() {
    if [[ ! -f "$SUMMARY_CSV" ]]; then
        echo "run_name,split,combiner,wall_time_sec,map_input_records,map_output_records,combine_input_records,combine_output_records,reduce_input_records,reduce_output_records,hdfs_bytes_read,reduce_shuffle_bytes,job_id" > "$SUMMARY_CSV"
    fi
}

extract_counter() {
    local log_file="$1"
    local pattern="$2"
    local val
    val="$(grep -E "^\s*${pattern}=" "$log_file" | tail -n 1 | awk -F= '{print $2}' | tr -d '[:space:]' || true)"
    echo "${val:-0}"
}

run_job() {
    local split="$1"      # 1m | 3m | 6m | 12m
    local mode="$2"       # with_combiner | no_combiner
    local run_name="${split}_${mode}"

    local in_path="${HDFS_IN_BASE}/trips_${split}.csv"
    local out_path="${HDFS_OUT_BASE}/out_${run_name}"
    local log_file="${LOG_DIR}/mapreduce_${run_name}.log"
    local out_tsv="${LOG_DIR}/mr_output_${run_name}.tsv"

    echo "========================================================================"
    echo "[RUN] ${run_name} | Input: ${in_path} | Output: ${out_path}"
    echo "========================================================================"

    # Remove previous HDFS output directory automatically
    hdfs dfs -rm -r -f "$out_path" >/dev/null 2>&1 || true

    local start_ts end_ts elapsed
    start_ts="$(date +%s.%N)"

    local cmd=(
        hadoop jar "$STREAMING_JAR"
        -D "mapreduce.job.name=NYC_Taxi_Zone_Summary_${run_name}"
        -D mapreduce.job.reduces=1
    )

    if [[ "$mode" == "with_combiner" ]]; then
        cmd+=(
            -files "$STAGE_DIR/mapper.py,$STAGE_DIR/combiner.py,$STAGE_DIR/reducer.py"
            -mapper "python3 mapper.py"
            -combiner "python3 combiner.py"
            -reducer "python3 reducer.py"
        )
    elif [[ "$mode" == "no_combiner" ]]; then
        cmd+=(
            -files "$STAGE_DIR/mapper.py,$STAGE_DIR/reducer.py"
            -mapper "python3 mapper.py"
            -reducer "python3 reducer.py"
        )
    else
        echo "ERROR: Invalid mode '$mode'. Use 'with_combiner' or 'no_combiner'." >&2
        exit 1
    fi

    cmd+=(-input "$in_path" -output "$out_path")

    if [[ "${QUIET:-0}" == "1" ]]; then
        "${cmd[@]}" > "$log_file" 2>&1
    else
        "${cmd[@]}" 2>&1 | tee "$log_file"
    fi

    end_ts="$(date +%s.%N)"
    elapsed="$(python3 -c "print(f'{${end_ts} - ${start_ts}:.2f}')")"

    # Save job output from HDFS locally for verification & inspection
    hdfs dfs -cat "${out_path}/part-*" > "$out_tsv"

    # Extract key Hadoop Job Counters from log
    local map_in map_out comb_in comb_out red_in red_out hdfs_read shuffle_bytes job_id
    map_in="$(extract_counter "$log_file" "Map input records")"
    map_out="$(extract_counter "$log_file" "Map output records")"
    comb_in="$(extract_counter "$log_file" "Combine input records")"
    comb_out="$(extract_counter "$log_file" "Combine output records")"
    red_in="$(extract_counter "$log_file" "Reduce input records")"
    red_out="$(extract_counter "$log_file" "Reduce output records")"
    hdfs_read="$(extract_counter "$log_file" "HDFS: Number of bytes read")"
    shuffle_bytes="$(extract_counter "$log_file" "Reduce shuffle bytes")"
    job_id="$(grep -oE "job_[0-9]+_[0-9]+" "$log_file" | head -n 1 || echo "N/A")"

    # Append timing footer to individual log file
    {
        echo ""
        echo "=== BENCHMARK SUMMARY (${run_name}) ==="
        echo "Job ID:                 ${job_id}"
        echo "Wall-Clock Time (sec):  ${elapsed}"
        echo "Map input records:      ${map_in}"
        echo "Map output records:     ${map_out}"
        echo "Combine input records:  ${comb_in}"
        echo "Combine output records: ${comb_out}"
        echo "Reduce input records:   ${red_in}"
        echo "Reduce output records:  ${red_out}"
        echo "HDFS bytes read:        ${hdfs_read}"
        echo "Reduce shuffle bytes:   ${shuffle_bytes}"
        echo "Output TSV saved to:    ${out_tsv}"
    } | tee -a "$log_file"

    # Update summary CSV (remove prior row for same run_name if re-run)
    init_summary_csv
    grep -v "^${run_name}," "$SUMMARY_CSV" > "${SUMMARY_CSV}.tmp" || true
    mv "${SUMMARY_CSV}.tmp" "$SUMMARY_CSV"
    echo "${run_name},${split},${mode},${elapsed},${map_in},${map_out},${comb_in},${comb_out},${red_in},${red_out},${hdfs_read},${shuffle_bytes},${job_id}" >> "$SUMMARY_CSV"
}

ACTION="${1:-all}"

case "$ACTION" in
    all)
        # 1. Combiner comparison on 1m
        run_job "1m" "no_combiner"
        run_job "1m" "with_combiner"
        # 2. Scalability across 3m, 6m, 12m with combiner (1m already completed above)
        run_job "3m" "with_combiner"
        run_job "6m" "with_combiner"
        run_job "12m" "with_combiner"
        ;;
    combiner)
        run_job "1m" "no_combiner"
        run_job "1m" "with_combiner"
        ;;
    scalability)
        run_job "1m" "with_combiner"
        run_job "3m" "with_combiner"
        run_job "6m" "with_combiner"
        run_job "12m" "with_combiner"
        ;;
    single)
        if [[ $# -lt 3 ]]; then
            echo "Usage: $0 single <1m|3m|6m|12m> <with_combiner|no_combiner>" >&2
            exit 1
        fi
        run_job "$2" "$3"
        ;;
    *)
        echo "Unknown action: $ACTION" >&2
        echo "Usage: $0 [all|combiner|scalability|single <split> <mode>]" >&2
        exit 1
        ;;
esac

echo ""
echo "=== ALL REQUESTED RUNS COMPLETE ==="
echo "Benchmark table saved to: $SUMMARY_CSV"
cat "$SUMMARY_CSV"
