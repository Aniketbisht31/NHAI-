import time
import threading
import logging
from concurrent import futures
import grpc

from protos import mapreduce_pb2
from protos import mapreduce_pb2_grpc

logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(levelname)s: %(message)s")

class MasterServicer(mapreduce_pb2_grpc.MapReduceServiceServicer):
    def __init__(self, input_files, reduce_partitions):
        self.lock = threading.Lock()
        self.input_files = input_files
        self.reduce_partitions = reduce_partitions
        
        # System states: "MAP", "REDUCE", "COMPLETED"
        self.phase = "MAP"
        
        # Worker registration: worker_id -> {address, last_heartbeat, status, cpu, memory, current_task}
        self.workers = {}
        self.worker_counter = 0
        
        # Map tasks: task_id -> {status: "IDLE"|"IN_PROGRESS"|"COMPLETED", worker_id, file, start_time}
        self.map_tasks = {}
        for idx, file in enumerate(input_files):
            task_id = f"map_{idx}"
            self.map_tasks[task_id] = {
                "status": "IDLE",
                "worker_id": None,
                "file": file,
                "start_time": 0.0
            }
            
        # Reduce tasks: task_id -> {status: "IDLE"|"IN_PROGRESS"|"COMPLETED", worker_id, partition, start_time}
        self.reduce_tasks = {}
        for p in range(reduce_partitions):
            task_id = f"reduce_{p}"
            self.reduce_tasks[task_id] = {
                "status": "IDLE",
                "worker_id": None,
                "partition": p,
                "start_time": 0.0
            }
            
        # Log events for dashboard visualization
        self.event_log = []
        self.add_event("Master initialized. Phases: Map -> Reduce.")

        # Start the heartbeat monitoring thread
        self.shutdown_event = threading.Event()
        self.heartbeat_thread = threading.Thread(target=self._monitor_heartbeats, daemon=True)
        self.heartbeat_thread.start()

    def add_event(self, msg):
        timestamp = time.strftime("%H:%M:%S")
        event = f"[{timestamp}] {msg}"
        self.event_log.append(event)
        logging.info(msg)

    def RegisterWorker(self, request, context):
        with self.lock:
            self.worker_counter += 1
            worker_id = f"worker_{self.worker_counter}"
            self.workers[worker_id] = {
                "address": request.worker_address,
                "last_heartbeat": time.time(),
                "status": "ACTIVE",
                "cpu": 0.0,
                "memory": 0.0,
                "current_task": "None"
            }
            self.add_event(f"Worker registered: {worker_id} at {request.worker_address}")
            return mapreduce_pb2.RegisterResponse(worker_id=worker_id)

    def SendHeartbeat(self, request, context):
        with self.lock:
            worker_id = request.worker_id
            if worker_id in self.workers:
                worker = self.workers[worker_id]
                # If a dead worker comes back, reactivate it
                if worker["status"] == "DEAD":
                    self.add_event(f"Worker {worker_id} re-connected (was marked DEAD).")
                worker["status"] = "ACTIVE"
                worker["last_heartbeat"] = time.time()
                worker["cpu"] = request.cpu_usage
                worker["memory"] = request.memory_usage
                
                # Check if job is completed to notify worker to shutdown
                terminate = (self.phase == "COMPLETED")
                return mapreduce_pb2.HeartbeatResponse(ack=True, terminate=terminate)
            else:
                # Unknown worker, tell it to terminate
                return mapreduce_pb2.HeartbeatResponse(ack=False, terminate=True)

    def GetTask(self, request, context):
        with self.lock:
            worker_id = request.worker_id
            if worker_id not in self.workers or self.workers[worker_id]["status"] == "DEAD":
                return mapreduce_pb2.GetTaskResponse(task_type=mapreduce_pb2.SHUTDOWN)
                
            self.workers[worker_id]["last_heartbeat"] = time.time()
            
            # Map Phase Coordination
            if self.phase == "MAP":
                # Find an idle map task
                for task_id, task in self.map_tasks.items():
                    if task["status"] == "IDLE":
                        task["status"] = "IN_PROGRESS"
                        task["worker_id"] = worker_id
                        task["start_time"] = time.time()
                        self.workers[worker_id]["current_task"] = task_id
                        self.add_event(f"Assigned Map task {task_id} to {worker_id} (file: {task['file']})")
                        return mapreduce_pb2.GetTaskResponse(
                            task_type=mapreduce_pb2.MAP,
                            task_id=task_id,
                            input_files=[task["file"]],
                            reduce_partitions=self.reduce_partitions
                        )
                # If no map tasks are idle, but some are in progress, tell worker to wait
                any_map_in_progress = any(t["status"] == "IN_PROGRESS" for t in self.map_tasks.values())
                if any_map_in_progress:
                    self.workers[worker_id]["current_task"] = "Waiting (Map Phase)"
                    return mapreduce_pb2.GetTaskResponse(task_type=mapreduce_pb2.WAIT)
                else:
                    # All map tasks are completed! Transition to REDUCE phase
                    self.phase = "REDUCE"
                    self.add_event("All Map tasks completed. Transitioning to REDUCE phase.")

            # Reduce Phase Coordination
            if self.phase == "REDUCE":
                # Find an idle reduce task
                for task_id, task in self.reduce_tasks.items():
                    if task["status"] == "IDLE":
                        task["status"] = "IN_PROGRESS"
                        task["worker_id"] = worker_id
                        task["start_time"] = time.time()
                        self.workers[worker_id]["current_task"] = task_id
                        
                        # Generate the list of intermediate files for this partition Y.
                        # Files format: mr-intermediate-taskID-partitionY
                        intermediate_files = []
                        for map_id in self.map_tasks.keys():
                            intermediate_files.append(f"mr-intermediate-{map_id}-{task['partition']}")
                            
                        self.add_event(f"Assigned Reduce task {task_id} to {worker_id} (partition {task['partition']})")
                        return mapreduce_pb2.GetTaskResponse(
                            task_type=mapreduce_pb2.REDUCE,
                            task_id=task_id,
                            input_files=intermediate_files,
                            reduce_partitions=self.reduce_partitions,
                            partition_id=task["partition"]
                        )
                # If no reduce tasks are idle, but some are in progress, tell worker to wait
                any_reduce_in_progress = any(t["status"] == "IN_PROGRESS" for t in self.reduce_tasks.values())
                if any_reduce_in_progress:
                    self.workers[worker_id]["current_task"] = "Waiting (Reduce Phase)"
                    return mapreduce_pb2.GetTaskResponse(task_type=mapreduce_pb2.WAIT)
                else:
                    # All reduce tasks are completed! Job finished
                    self.phase = "COMPLETED"
                    self.add_event("All Reduce tasks completed. Job marked COMPLETED.")

            # Completed / Shutdown Phase
            self.workers[worker_id]["current_task"] = "Shutdown"
            return mapreduce_pb2.GetTaskResponse(task_type=mapreduce_pb2.SHUTDOWN)

    def ReportTask(self, request, context):
        with self.lock:
            worker_id = request.worker_id
            task_id = request.task_id
            task_type = request.task_type
            success = request.success
            
            if worker_id in self.workers:
                self.workers[worker_id]["current_task"] = "None"
                
            if success:
                if task_type == mapreduce_pb2.MAP:
                    if task_id in self.map_tasks and self.map_tasks[task_id]["worker_id"] == worker_id:
                        self.map_tasks[task_id]["status"] = "COMPLETED"
                        self.add_event(f"Map task {task_id} completed successfully by {worker_id}")
                elif task_type == mapreduce_pb2.REDUCE:
                    if task_id in self.reduce_tasks and self.reduce_tasks[task_id]["worker_id"] == worker_id:
                        self.reduce_tasks[task_id]["status"] = "COMPLETED"
                        self.add_event(f"Reduce task {task_id} completed successfully by {worker_id}")
            else:
                self.add_event(f"Task {task_id} failed on {worker_id}: {request.error_message}. Rescheduling.")
                # Reset task to IDLE
                if task_type == mapreduce_pb2.MAP:
                    if task_id in self.map_tasks:
                        self.map_tasks[task_id]["status"] = "IDLE"
                        self.map_tasks[task_id]["worker_id"] = None
                elif task_type == mapreduce_pb2.REDUCE:
                    if task_id in self.reduce_tasks:
                        self.reduce_tasks[task_id]["status"] = "IDLE"
                        self.reduce_tasks[task_id]["worker_id"] = None
                        
            return mapreduce_pb2.ReportTaskResponse(ack=True)

    def _monitor_heartbeats(self):
        """
        Background monitoring of heartbeats. Marks workers dead and redistributes tasks.
        """
        while not self.shutdown_event.is_set():
            time.sleep(1.0)
            with self.lock:
                now = time.time()
                for worker_id, worker in list(self.workers.items()):
                    if worker["status"] == "ACTIVE" and (now - worker["last_heartbeat"]) > 4.0:
                        # Mark worker as DEAD
                        worker["status"] = "DEAD"
                        worker["current_task"] = "DEAD"
                        self.add_event(f"Worker {worker_id} heartbeat timeout! Marking DEAD.")
                        
                        # Find any tasks assigned to this worker that are in progress, and reschedule them
                        for map_id, task in self.map_tasks.items():
                            if task["status"] == "IN_PROGRESS" and task["worker_id"] == worker_id:
                                task["status"] = "IDLE"
                                task["worker_id"] = None
                                self.add_event(f"Map task {map_id} orphaned by dead worker {worker_id}. Rescheduling.")
                                
                        for reduce_id, task in self.reduce_tasks.items():
                            if task["status"] == "IN_PROGRESS" and task["worker_id"] == worker_id:
                                task["status"] = "IDLE"
                                task["worker_id"] = None
                                self.add_event(f"Reduce task {reduce_id} orphaned by dead worker {worker_id}. Rescheduling.")

def serve_master(port, input_files, reduce_partitions):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    master_servicer = MasterServicer(input_files, reduce_partitions)
    mapreduce_pb2_grpc.add_MapReduceServiceServicer_to_server(master_servicer, server)
    server.add_insecure_port(f"[::]:{port}")
    server.start()
    logging.info(f"Master gRPC server started on port {port}")
    return server, master_servicer
