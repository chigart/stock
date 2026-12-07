#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"
PYTHON="${SPARK_PYTHON:-$PROJECT_ROOT/.venv-spark/bin/python}"
SPARK_MASTER_PORT="${SPARK_MASTER_PORT:-7077}"
SPARK_MASTER_WEBUI_PORT="${SPARK_MASTER_WEBUI_PORT:-8081}"
SPARK_WORKER_WEBUI_PORT="${SPARK_WORKER_WEBUI_PORT:-8082}"
SPARK_WORKER_CORES="${SPARK_WORKER_CORES:-2}"
SPARK_WORKER_MEMORY="${SPARK_WORKER_MEMORY:-2g}"
SPARK_DIR="$PROJECT_ROOT/data/spark/standalone"
SPARK_PID_DIR="$SPARK_DIR/pids"
SPARK_LOG_DIR="$SPARK_DIR/logs"

if [[ ! -x "$PYTHON" ]]; then
    printf 'Python 3.11 Spark environment not found: %s\nRun make spark-setup.\n' "$PYTHON" >&2
    exit 1
fi

if ! command -v java >/dev/null 2>&1; then
    printf 'Java 17, 21, or 25 is required to run Spark Standalone.\n' >&2
    exit 1
fi

SPARK_HOME="$("$PYTHON" -c 'from pathlib import Path; import pyspark; print(Path(pyspark.__file__).parent)')"
SPARK_DAEMON="$SPARK_HOME/sbin/spark-daemon.sh"
if [[ ! -x "$SPARK_DAEMON" ]]; then
    printf 'PySpark standalone daemon launcher not found: %s\n' "$SPARK_DAEMON" >&2
    exit 1
fi

mkdir -p "$SPARK_PID_DIR" "$SPARK_LOG_DIR" "$SPARK_DIR/worker"
export SPARK_HOME SPARK_PID_DIR SPARK_LOG_DIR
export SPARK_WORKER_DIR="$SPARK_DIR/worker"
export PYSPARK_PYTHON="$PYTHON"
if [[ -n "${PYTHONPATH:-}" ]]; then
    export PYTHONPATH="$PROJECT_ROOT/src:$PYTHONPATH"
else
    export PYTHONPATH="$PROJECT_ROOT/src"
fi

docker_gateway="$(
    docker network inspect bridge --format '{{(index .IPAM.Config 0).Gateway}}'
)"
if [[ ! "$docker_gateway" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    printf 'Could not resolve Docker bridge gateway: %s\n' "$docker_gateway" >&2
    exit 1
fi

pid_is_running() {
    local pid_file="$1"
    [[ -s "$pid_file" ]] && kill -0 "$(cat "$pid_file")" 2>/dev/null
}

master_pid_file="$SPARK_PID_DIR/spark-$(id -un)-org.apache.spark.deploy.master.Master-1.pid"
worker_pid_file="$SPARK_PID_DIR/spark-$(id -un)-org.apache.spark.deploy.worker.Worker-1.pid"

case "${1:-}" in
    start)
        if pid_is_running "$master_pid_file" && pid_is_running "$worker_pid_file"; then
            printf 'Spark Standalone master and worker are already running.\n'
            exit 0
        fi
        if ! pid_is_running "$master_pid_file"; then
            SPARK_MASTER_HOST="$docker_gateway" \
                "$SPARK_DAEMON" start org.apache.spark.deploy.master.Master 1 \
                --host "$docker_gateway" \
                --port "$SPARK_MASTER_PORT" \
                --webui-port "$SPARK_MASTER_WEBUI_PORT"
        fi
        if ! pid_is_running "$worker_pid_file"; then
            "$SPARK_DAEMON" start org.apache.spark.deploy.worker.Worker 1 \
                --host "$docker_gateway" \
                --port 0 \
                --webui-port "$SPARK_WORKER_WEBUI_PORT" \
                --cores "$SPARK_WORKER_CORES" \
                --memory "$SPARK_WORKER_MEMORY" \
                "spark://$docker_gateway:$SPARK_MASTER_PORT"
        fi
        printf 'Spark Standalone started at spark://%s:%s\n' "$docker_gateway" "$SPARK_MASTER_PORT"
        ;;
    stop)
        "$SPARK_DAEMON" stop org.apache.spark.deploy.worker.Worker 1
        "$SPARK_DAEMON" stop org.apache.spark.deploy.master.Master 1
        ;;
    status)
        if pid_is_running "$master_pid_file" && pid_is_running "$worker_pid_file"; then
            printf 'Spark Standalone is running (master %s, worker %s).\n' \
                "$(cat "$master_pid_file")" "$(cat "$worker_pid_file")"
        else
            printf 'Spark Standalone is not fully running.\n' >&2
            exit 1
        fi
        ;;
    *)
        printf 'Usage: %s {start|stop|status}\n' "$0" >&2
        exit 2
        ;;
esac
