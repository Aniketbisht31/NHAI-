import os
import sys
import time
import subprocess
import argparse
import logging
import shutil
from rich.live import Live
from rich.layout import Layout
from rich.panel import Panel
from rich.table import Table
from rich.progress import Progress, BarColumn, TextColumn, TaskProgressColumn
from rich.console import Console
from rich.columns import Columns

from master import serve_master

# Setup console for rendering
console = Console()

def cleanup_previous_runs(temp_dir="mr_temp"):
    """
    Remove previous intermediate files to ensure a clean run.
    """
    if os.path.exists(temp_dir):
        shutil.rmtree(temp_dir)
    os.makedirs(temp_dir, exist_ok=True)

def merge_outputs(temp_dir="mr_temp", output_file="mr-out-merged.txt"):
    """
    Merge partition outputs (mr-out-*) into a single sorted output file.
    """
    merged_data = []
    for file_name in os.listdir(temp_dir):
        if file_name.startswith("mr-out-") and file_name.endswith(".txt"):
            file_path = os.path.join(temp_dir, file_name)
            with open(file_path, "r", encoding="utf-8") as f:
                for line in f:
                    if line.strip():
                        merged_data.append(line)
                        
    # Sort merged results by key
    merged_data.sort(key=lambda line: line.split(" ")[0])
    
    with open(output_file, "w", encoding="utf-8") as f:
        f.writelines(merged_data)
    return len(merged_data)

def make_layout() -> Layout:
    """
    Create a clean two-column grid layout with header, tables, and events panel.
    """
    layout = Layout()
    layout.split(
        Layout(name="header", size=4),
        Layout(name="body", ratio=1),
        Layout(name="footer", size=10)
    )
    layout["body"].split_row(
        Layout(name="workers_panel", ratio=1),
        Layout(name="tasks_panel", ratio=1)
    )
    return layout

def update_dashboard(layout, servicer, start_time, map_progress, reduce_progress):
    """
    Generate layout content representing current master and worker states.
    """
    elapsed = time.time() - start_time
    
    # 1. Header
    phase_colors = {"MAP": "yellow", "REDUCE": "cyan", "COMPLETED": "green"}
    phase_color = phase_colors.get(servicer.phase, "white")
    
    header_table = Table.grid(expand=True)
    header_table.add_column(justify="left")
    header_table.add_column(justify="right")
    
    header_table.add_row(
        f"[bold white]MapReduce Distributed Framework[/] | Phase: [{phase_color} bold]{servicer.phase}[/]",
        f"Elapsed Time: [bold yellow]{elapsed:.1f}s[/]"
    )
    
    # Generate progress bars in header
    progress_bars = Table.grid(expand=True)
    progress_bars.add_column(ratio=1)
    progress_bars.add_column(ratio=1)
    
    map_text = f"Map Progress: {map_progress.completed}/{map_progress.total}"
    reduce_text = f"Reduce Progress: {reduce_progress.completed}/{reduce_progress.total}"
    
    progress_bars.add_row(
        f"[yellow]{map_text}[/] " + ("█" * int(map_progress.percentage/5)).ljust(20, "░"),
        f"[cyan]{reduce_text}[/] " + ("█" * int(reduce_progress.percentage/5)).ljust(20, "░")
    )
    
    header_table.add_row(progress_bars)
    
    layout["header"].update(Panel(header_table, title="System Overview", border_style="blue"))
    
    # 2. Workers Table Panel
    workers_table = Table(expand=True, show_header=True, header_style="bold magenta")
    workers_table.add_column("Worker ID", style="dim", width=12)
    workers_table.add_column("Address", width=16)
    workers_table.add_column("Status", width=10)
    workers_table.add_column("CPU %", justify="right")
    workers_table.add_column("Memory %", justify="right")
    workers_table.add_column("Current Task", style="italic cyan")
    
    for w_id, w_info in list(servicer.workers.items()):
        status_str = f"[green]ACTIVE[/]" if w_info["status"] == "ACTIVE" else f"[red bold]DEAD[/]"
        cpu_val = w_info["cpu"]
        mem_val = w_info["memory"]
        
        cpu_str = f"[green]{cpu_val:.1f}%[/]" if cpu_val < 50 else f"[yellow]{cpu_val:.1f}%[/]" if cpu_val < 80 else f"[red]{cpu_val:.1f}%[/]"
        mem_str = f"[green]{mem_val:.1f}%[/]" if mem_val < 60 else f"[yellow]{mem_val:.1f}%[/]"
        
        workers_table.add_row(
            w_id,
            w_info["address"],
            status_str,
            cpu_str,
            mem_str,
            w_info["current_task"]
        )
        
    layout["workers_panel"].update(Panel(workers_table, title="Worker Telemetry", border_style="magenta"))
    
    # 3. Tasks Status Panel
    tasks_table = Table(expand=True, show_header=True, header_style="bold blue")
    tasks_table.add_column("Task ID", style="bold")
    tasks_table.add_column("Type", width=8)
    tasks_table.add_column("Status", width=12)
    tasks_table.add_column("Worker ID", width=12)
    tasks_table.add_column("Duration")
    
    now = time.time()
    # List active or recent tasks to avoid overflow (max 8 tasks)
    all_tasks_shown = 0
    
    # Display Map Tasks
    for t_id, t in servicer.map_tasks.items():
        if all_tasks_shown >= 8:
            break
        if t["status"] != "COMPLETED":
            duration = f"{now - t['start_time']:.1f}s" if t["status"] == "IN_PROGRESS" else "-"
            status_color = "yellow" if t["status"] == "IN_PROGRESS" else "grey"
            tasks_table.add_row(
                t_id,
                "Map",
                f"[{status_color}]{t['status']}[/]",
                t["worker_id"] if t["worker_id"] else "-",
                duration
            )
            all_tasks_shown += 1
            
    # If room, fill with Completed or Reduce tasks
    for t_id, t in servicer.reduce_tasks.items():
        if all_tasks_shown >= 8:
            break
        if t["status"] != "COMPLETED":
            duration = f"{now - t['start_time']:.1f}s" if t["status"] == "IN_PROGRESS" else "-"
            status_color = "cyan" if t["status"] == "IN_PROGRESS" else "grey"
            tasks_table.add_row(
                t_id,
                "Reduce",
                f"[{status_color}]{t['status']}[/]",
                t["worker_id"] if t["worker_id"] else "-",
                duration
            )
            all_tasks_shown += 1
            
    # Add a row for counts if table is clean
    idle_map = sum(1 for t in servicer.map_tasks.values() if t["status"] == "IDLE")
    prog_map = sum(1 for t in servicer.map_tasks.values() if t["status"] == "IN_PROGRESS")
    comp_map = sum(1 for t in servicer.map_tasks.values() if t["status"] == "COMPLETED")
    
    idle_red = sum(1 for t in servicer.reduce_tasks.values() if t["status"] == "IDLE")
    prog_red = sum(1 for t in servicer.reduce_tasks.values() if t["status"] == "IN_PROGRESS")
    comp_red = sum(1 for t in servicer.reduce_tasks.values() if t["status"] == "COMPLETED")
    
    summary_text = (
        f"[yellow]Map Tasks:[/] Idle: {idle_map} | Active: {prog_map} | Done: {comp_map}\n"
        f"[cyan]Reduce Tasks:[/] Idle: {idle_red} | Active: {prog_red} | Done: {comp_red}"
    )
    
    layout["tasks_panel"].update(
        Panel(
            Columns([tasks_table, Panel(summary_text, title="Task State Summary", border_style="dim")]),
            title="Task Scheduler Queue",
            border_style="blue"
        )
    )
    
    # 4. Event Logs
    recent_events = servicer.event_log[-8:]
    logs_str = "\n".join(recent_events)
    layout["footer"].update(Panel(logs_str, title="Real-time Event Logs", border_style="green"))

class ProgressTracker:
    def __init__(self, total):
        self.total = total
        self.completed = 0
        self.percentage = 0.0

    def update(self, completed):
        self.completed = completed
        if self.total > 0:
            self.percentage = (completed / self.total) * 100
        else:
            self.percentage = 100.0

def run_job(args):
    cleanup_previous_runs()
    
    input_files = []
    if os.path.exists(args.input_dir):
        input_files = [os.path.join(args.input_dir, f) for f in os.listdir(args.input_dir) if f.endswith(".txt")]
        
    if not input_files:
        console.print(f"[bold red]Error:[/] No text files found in input directory '{args.input_dir}'. Please generate data first.")
        sys.exit(1)
        
    console.print(f"[bold green]Starting MapReduce Job Coordination...[/]")
    console.print(f"Loaded {len(input_files)} input files.")
    console.print(f"Reduce partitions: {args.reducers}")
    
    # 1. Start Master Server
    server, servicer = serve_master(args.port, input_files, args.reducers)
    master_addr = f"localhost:{args.port}"
    
    # Track progress
    map_tracker = ProgressTracker(len(input_files))
    reduce_tracker = ProgressTracker(args.reducers)
    
    # 2. Spawn Workers
    workers_subprocesses = []
    worker_logs = []
    
    # We create a log directory for worker outputs so they don't break our dashboard TUI
    os.makedirs("worker_logs", exist_ok=True)
    
    for i in range(args.workers):
        log_file = open(f"worker_logs/worker_{i+1}.log", "w", encoding="utf-8")
        worker_logs.append(log_file)
        
        # Start worker subprocess
        p = subprocess.Popen(
            [sys.executable, "worker.py", master_addr, args.job],
            stdout=log_file,
            stderr=log_file
        )
        workers_subprocesses.append((f"worker_{i+1}", p))
        
    servicer.add_event(f"Spawned {args.workers} worker processes.")
    
    # 3. Live Dashboard Loop
    dashboard_layout = make_layout()
    start_time = time.time()
    
    worker_killed = False
    
    try:
        with Live(dashboard_layout, refresh_per_second=10) as live:
            while servicer.phase != "COMPLETED":
                time.sleep(0.1)
                
                # Check task statuses
                completed_maps = sum(1 for t in servicer.map_tasks.values() if t["status"] == "COMPLETED")
                completed_reduces = sum(1 for t in servicer.reduce_tasks.values() if t["status"] == "COMPLETED")
                
                map_tracker.update(completed_maps)
                reduce_tracker.update(completed_reduces)
                
                # Fault Injection Logic
                if args.kill_worker and not worker_killed:
                    # Let's say we kill a worker when 40% of Map tasks are complete
                    map_percent = map_tracker.percentage
                    if map_percent >= args.kill_at and len(workers_subprocesses) > 0:
                        # Kill the first worker in list
                        w_name, proc = workers_subprocesses[0]
                        servicer.add_event(f"[Fault Injector] Simulating Node Crash: Terminating {w_name}...")
                        proc.kill()
                        
                        # Remove it from active trackers
                        workers_subprocesses.pop(0)
                        worker_killed = True
                        servicer.add_event(f"[Fault Injector] Killed subprocess for {w_name}.")
                
                # Redraw Layout
                update_dashboard(dashboard_layout, servicer, start_time, map_tracker, reduce_tracker)
                
            # Final redraw to show COMPLETED status
            map_tracker.update(len(servicer.map_tasks))
            reduce_tracker.update(args.reducers)
            update_dashboard(dashboard_layout, servicer, start_time, map_tracker, reduce_tracker)
            
    except KeyboardInterrupt:
        servicer.add_event("Job interrupted by user.")
    finally:
        # Stop Master Server monitoring threads and gRPC listener
        servicer.shutdown_event.set()
        server.stop(grace=1)
        
        # Cleanup worker processes
        console.print("[bold yellow]Cleaning up worker subprocesses...[/]")
        for w_name, p in workers_subprocesses:
            try:
                p.terminate()
                p.wait(timeout=2)
            except Exception:
                p.kill()
                
        # Close file handles
        for log in worker_logs:
            log.close()
            
    # 4. Merge outputs
    if servicer.phase == "COMPLETED":
        console.print("[bold green]Job successfully finished![/]")
        merged_count = merge_outputs()
        console.print(f"Merged output generated at '[bold green]mr-out-merged.txt[/]' with {merged_count} unique items.")
    else:
        console.print("[bold red]Job failed to complete successfully.[/]")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Orchestrator for Distributed MapReduce.")
    parser.add_argument("--workers", type=int, default=3, help="Number of worker nodes to spin up")
    parser.add_argument("--reducers", type=int, default=4, help="Number of reducer partitions")
    parser.add_argument("--job", type=str, default="wordcount", choices=["wordcount", "invertedindex"], help="Job to run")
    parser.add_argument("--input-dir", type=str, default="input_data", help="Directory of text inputs")
    parser.add_argument("--port", type=int, default=50051, help="Port for master gRPC server")
    parser.add_argument("--kill-worker", action="store_true", help="Simulate a node failure mid-execution")
    parser.add_argument("--kill-at", type=float, default=40.0, help="Map progress percentage threshold to kill worker")
    
    args = parser.parse_args()
    run_job(args)
