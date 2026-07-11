# Distributed MapReduce Framework in Python (gRPC, Fault-Tolerant)

A production-grade, distributed MapReduce framework built from scratch in Python using gRPC for master-worker coordination. It features heartbeat-based fault detection, automatic task redistribution, and a real-time terminal dashboard (`rich` TUI) to visualize state updates and node failures.

## Key Features
* **gRPC Coordination**: Lightweight remote procedure calls for worker registration, task assignments, heartbeats, and status reports.
* **Heartbeat-Based Fault Detection**: Master monitors active workers in a background thread and flags workers as dead if they miss heartbeats.
* **Automatic Task Redistribution**: Tasks orphaned by dead workers are automatically reverted to `IDLE` and rescheduled.
* **Atomic Output Writes**: Workers write intermediate partition files and final outputs to temporary names first, atomically renaming them upon successful completion to prevent partial data corruption.
* **Process-Independent Hashing**: Key partitioning uses MD5-based stable hashing, preventing process-specific hash-randomization mismatch across distributed workers.
* **Live CLI Dashboard**: Beautiful `rich` live terminal UI displaying real-time worker latency, CPU/memory telemetry, job progress bars, and scrolling event logs.

---

## Directory Structure
```
├── protos/
│   ├── mapreduce.proto             # Protobuf definitions
│   ├── mapreduce_pb2.py            # Compiled protobuf messages
│   └── mapreduce_pb2_grpc.py       # Compiled gRPC stubs
├── input_data/                     # Directory for text inputs
├── worker_logs/                    # Stdout/Stderr logs from background workers
├── generate_data.py                # Test corpus generator script
├── tasks.py                        # User-defined Map and Reduce jobs (WordCount, InvertedIndex)
├── master.py                       # Master server containing task scheduler and heartbeat checker
├── worker.py                       # Worker loop, executor, and telemetry heartbeat thread
├── run_job.py                      # Orchestrator runner with Rich Live TUI and fault injector
├── requirements.txt                # Project dependencies
└── README.md                       # Documentation
```

---

## Setup Instructions

### 1. Create and Activate Virtual Environment
```bash
python -m venv .venv
# On Windows PowerShell:
.venv\Scripts\Activate.ps1
# On Linux/macOS:
source .venv/bin/activate
```

### 2. Install Dependencies
```bash
pip install -r requirements.txt
```

### 3. Compile Protobuf Definitions
If you modify `protos/mapreduce.proto`, recompile the stubs:
```bash
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. protos/mapreduce.proto
```

---

## Usage Guide

### Step 1: Generate Test Data
Use `generate_data.py` to create a semi-realistic text corpus (e.g., 20MB split across 15 input files):
```bash
python generate_data.py --files 15 --size-mb 20
```

### Step 2: Run standard MapReduce Job
Boot the master and workers, then run a standard WordCount job:
```bash
python run_job.py --workers 3 --reducers 4 --job wordcount
```
You will see the live terminal UI update in real-time. Once the job finishes, the final output will be merged and sorted inside `mr-out-merged.txt`.

### Step 3: Run with Fault Injection (Node Crash Simulation)
To simulate a worker crashing mid-run, add the `--kill-worker` flag:
```bash
python run_job.py --workers 3 --reducers 4 --kill-worker
```
#### What to observe:
1. One of the worker processes is force-killed at a specific progress threshold.
2. The Master event log detects the heartbeat loss within 4-5 seconds:
   `Worker worker_X heartbeat timeout! Marking DEAD.`
3. The Master logs task orphaning and redistribution:
4. `Map task map_Y orphaned by dead worker worker_X. Rescheduling.`
5. The remaining active workers pick up the task.
6. The job completes successfully, yielding the exact same output counts as the standard run without data loss.
   
