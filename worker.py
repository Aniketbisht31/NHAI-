import os
import sys
import time
import json
import random
import threading
import logging
import grpc
import hashlib
from collections import defaultdict

from protos import mapreduce_pb2
from protos import mapreduce_pb2_grpc
from tasks import get_job_functions

def stable_hash(key: str) -> int:
    return int(hashlib.md5(key.encode("utf-8")).hexdigest(), 16)

logging.basicConfig(level=logging.INFO, format="[%(asctime)s] Worker: %(message)s")

class Worker:
    def __init__(self, master_address, job_name, temp_dir="mr_temp"):
        self.master_address = master_address
        self.job_name = job_name
        self.temp_dir = temp_dir
        os.makedirs(self.temp_dir, exist_ok=True)
        
        self.worker_id = None
        self.channel = grpc.insecure_channel(self.master_address)
        self.stub = mapreduce_pb2_grpc.MapReduceServiceStub(self.channel)
        
        self.map_fn, self.reduce_fn = get_job_functions(job_name)
        self.shutdown_event = threading.Event()
        self.heartbeat_thread = None

        # Track active work for simulated CPU telemetry
        self.is_busy = False

    def register(self):
        try:
            response = self.stub.RegisterWorker(mapreduce_pb2.RegisterRequest(
                worker_address=f"localhost:{random.randint(20000, 30000)}" # simulate local address
            ))
            self.worker_id = response.worker_id
            logging.info(f"Registered with master. Received ID: {self.worker_id}")
            return True
        except grpc.RpcError as e:
            logging.error(f"Failed to register with master: {e}")
            return False

    def start_heartbeat(self):
        self.heartbeat_thread = threading.Thread(target=self._send_heartbeats, daemon=True)
        self.heartbeat_thread.start()

    def _send_heartbeats(self):
        while not self.shutdown_event.is_set():
            try:
                # Generate realistic CPU and Memory telemetry
                if self.is_busy:
                    cpu = random.uniform(60.0, 95.0)
                    memory = random.uniform(40.0, 60.0)
                else:
                    cpu = random.uniform(2.0, 15.0)
                    memory = random.uniform(10.0, 20.0)

                response = self.stub.SendHeartbeat(mapreduce_pb2.HeartbeatRequest(
                    worker_id=self.worker_id,
                    cpu_usage=cpu,
                    memory_usage=memory
                ))
                if response.terminate:
                    logging.info("Master requested worker termination.")
                    self.shutdown_event.set()
                    break
            except grpc.RpcError as e:
                logging.warning(f"Heartbeat failed: {e.details() if e.details() else e}")
            time.sleep(1.5)

    def run(self):
        if not self.register():
            return
            
        self.start_heartbeat()
        
        while not self.shutdown_event.is_set():
            try:
                response = self.stub.GetTask(mapreduce_pb2.GetTaskRequest(worker_id=self.worker_id))
                
                if response.task_type == mapreduce_pb2.MAP:
                    self.is_busy = True
                    self.execute_map(response.task_id, response.input_files[0], response.reduce_partitions)
                    self.is_busy = False
                    
                elif response.task_type == mapreduce_pb2.REDUCE:
                    self.is_busy = True
                    self.execute_reduce(response.task_id, response.input_files, response.partition_id)
                    self.is_busy = False
                    
                elif response.task_type == mapreduce_pb2.WAIT:
                    self.is_busy = False
                    # No tasks currently available, wait a bit
                    time.sleep(0.5)
                    
                elif response.task_type == mapreduce_pb2.SHUTDOWN:
                    logging.info("Received SHUTDOWN signal from Master. Exiting.")
                    break
            except grpc.RpcError as e:
                logging.error(f"Error polling for tasks: {e}")
                time.sleep(1.0)
                
        self.shutdown_event.set()
        self.channel.close()

    def execute_map(self, task_id, input_file, R):
        logging.info(f"Starting Map task {task_id} on file: {input_file}")
        try:
            # Read input file
            with open(input_file, "r", encoding="utf-8") as f:
                content = f.read()
                
            # Dictionary of intermediate files streams/writers for each partition
            temp_files = {}
            writers = {}
            
            try:
                for p in range(R):
                    # Write to temp files first to guarantee atomic creation
                    temp_path = os.path.join(self.temp_dir, f"temp-intermediate-{self.worker_id}-{task_id}-{p}.json")
                    temp_files[p] = temp_path
                    writers[p] = open(temp_path, "w", encoding="utf-8")
                
                # Run user Map function
                for key, value in self.map_fn(input_file, content):
                    # Partition by hash
                    partition_id = stable_hash(key) % R
                    # Write as JSON Lines
                    writers[partition_id].write(json.dumps([key, value]) + "\n")
                    
            finally:
                # Safely close all writers
                for writer in writers.values():
                    writer.close()
            
            # Atomic rename from temp files to final intermediate file paths
            output_files = []
            for p in range(R):
                final_path = os.path.join(self.temp_dir, f"mr-intermediate-{task_id}-{p}")
                if os.path.exists(final_path):
                    os.remove(final_path)
                os.rename(temp_files[p], final_path)
                output_files.append(final_path)
                
            # Report success
            self.stub.ReportTask(mapreduce_pb2.ReportTaskRequest(
                worker_id=self.worker_id,
                task_id=task_id,
                task_type=mapreduce_pb2.MAP,
                success=True,
                output_files=output_files
            ))
            logging.info(f"Completed Map task {task_id} successfully.")
            
        except Exception as e:
            logging.exception(f"Map task {task_id} failed")
            self.stub.ReportTask(mapreduce_pb2.ReportTaskRequest(
                worker_id=self.worker_id,
                task_id=task_id,
                task_type=mapreduce_pb2.MAP,
                success=False,
                error_message=str(e)
            ))

    def execute_reduce(self, task_id, intermediate_files, partition_id):
        logging.info(f"Starting Reduce task {task_id} for partition {partition_id}")
        try:
            # Map of key -> list of values
            kvs = defaultdict(list)
            
            for file_name in intermediate_files:
                file_path = os.path.join(self.temp_dir, os.path.basename(file_name))
                if not os.path.exists(file_path):
                    logging.warning(f"Intermediate file {file_path} not found. Skipping.")
                    continue
                    
                with open(file_path, "r", encoding="utf-8") as f:
                    for line in f:
                        if line.strip():
                            key, val = json.loads(line)
                            kvs[key].append(val)
            
            # Write results to temp output file
            temp_out_path = os.path.join(self.temp_dir, f"temp-out-{self.worker_id}-{task_id}")
            with open(temp_out_path, "w", encoding="utf-8") as f:
                # Sort keys to mimic real MapReduce behavior
                for key in sorted(kvs.keys()):
                    values = kvs[key]
                    result = self.reduce_fn(key, values)
                    f.write(f"{key} {result}\n")
            
            # Atomic rename to final output
            final_out_path = os.path.join(self.temp_dir, f"mr-out-{partition_id}.txt")
            if os.path.exists(final_out_path):
                os.remove(final_out_path)
            os.rename(temp_out_path, final_out_path)
            
            # Report success
            self.stub.ReportTask(mapreduce_pb2.ReportTaskRequest(
                worker_id=self.worker_id,
                task_id=task_id,
                task_type=mapreduce_pb2.REDUCE,
                success=True,
                output_files=[final_out_path]
            ))
            logging.info(f"Completed Reduce task {task_id} successfully.")
            
        except Exception as e:
            logging.exception(f"Reduce task {task_id} failed")
            self.stub.ReportTask(mapreduce_pb2.ReportTaskRequest(
                worker_id=self.worker_id,
                task_id=task_id,
                task_type=mapreduce_pb2.REDUCE,
                success=False,
                error_message=str(e)
            ))

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: python worker.py <master_address> <job_name>")
        sys.exit(1)
        
    master_addr = sys.argv[1]
    job = sys.argv[2]
    
    worker = Worker(master_addr, job)
    worker.run()
