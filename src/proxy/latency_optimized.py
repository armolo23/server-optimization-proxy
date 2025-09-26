from fastapi import FastAPI
from pydantic import BaseModel
from typing import Dict, List, Optional, Deque
import httpx
import time
from collections import deque, defaultdict
from threading import Lock, Event, Thread
import random

CLASSIFICATION_SERVER_URL = "http://localhost:8001/classify"

# Aggressive latency optimization parameters
MAX_BATCH_SIZE = 3   # Smaller batches for faster processing
T_MAX_WAIT_MS = 20   # Very low wait tolerance
T_COALESCE_MS = 2    # Minimal coalescing window
MIN_BATCH_SIZE = 1   # Process immediately when possible

app = FastAPI()

class ProxyRequest(BaseModel):
    sequence: str

class ProxyResponse(BaseModel):
    result: str

class MetricsResponse(BaseModel):
    requests_arrived_per_client: Dict[str, int]
    requests_completed_per_client: Dict[str, int]
    batch_sizes: List[int]
    throughput_rps: float
    total_requests: int
    average_batch_size: float

class PendingRequest:
    def __init__(self, sequence: str, client_id: str) -> None:
        self.sequence = sequence
        self.client_id = client_id
        self.arrival_time = time.time()
        self.event = Event()
        self.result: Optional[str] = None

# Priority queue - process shorter requests first for lower average latency
client_queues: Dict[str, Deque[PendingRequest]] = {
    'a': deque(),
    'b': deque()
}

metrics = {
    'requests_arrived': defaultdict(int),
    'requests_completed': defaultdict(int),
    'batch_sizes': [],
    'start_time': time.time()
}

queue_lock = Lock()
dispatcher_running = False
http_client: Optional[httpx.Client] = None

def determine_client_id(sequence: str) -> str:
    if sequence.startswith('a'):
        return 'a'
    elif sequence.startswith('b'):
        return 'b'
    else:
        return 'a' if len(sequence) <= 15 else 'b'

def form_latency_batch() -> List[PendingRequest]:
    """Latency-optimized batching: process requests as quickly as possible"""
    batch = []
    current_time = time.time()
    
    with queue_lock:
        # Check for any expired requests first - process immediately
        for client_id in ['a', 'b']:
            queue = client_queues[client_id]
            for req in list(queue):
                if (current_time - req.arrival_time) * 1000 > T_MAX_WAIT_MS:
                    queue.remove(req)
                    batch.append(req)
                    if len(batch) >= MAX_BATCH_SIZE:
                        return batch
        
        if batch:  # If we found expired requests, process them
            return batch
        
        # Otherwise, look for shortest requests to minimize processing time
        all_requests = []
        for client_id in ['a', 'b']:
            all_requests.extend(list(client_queues[client_id]))
        
        if not all_requests:
            return []
        
        # Sort by length (shortest first) for minimum batch processing time
        all_requests.sort(key=lambda r: len(r.sequence))
        
        # Take up to MAX_BATCH_SIZE shortest requests
        batch_size = min(len(all_requests), MAX_BATCH_SIZE)
        for req in all_requests[:batch_size]:
            client_queues[req.client_id].remove(req)
            batch.append(req)
    
    return batch

def process_batch(batch: List[PendingRequest]) -> None:
    global http_client
    
    if not batch or not http_client:
        return
    
    sequences = [req.sequence for req in batch]
    
    # Minimal retry logic for latency optimization
    try:
        classification_request = {"sequences": sequences}
        response = http_client.post(CLASSIFICATION_SERVER_URL, json=classification_request, timeout=5.0)
        
        if response.status_code == 200:
            data = response.json()
            results = data["results"]
            
            for i, req in enumerate(batch):
                req.result = results[i]
                req.event.set()
                metrics['requests_completed'][req.client_id] += 1
            
            metrics['batch_sizes'].append(len(batch))
            return
        else:
            raise Exception(f"Server error: {response.status_code}")
            
    except Exception as e:
        # Fail fast for latency optimization
        for req in batch:
            req.result = "error"
            req.event.set()

def dispatcher_worker() -> None:
    global dispatcher_running, http_client
    
    http_client = httpx.Client()
    
    while dispatcher_running:
        try:
            time.sleep(T_COALESCE_MS / 1000.0)
            
            total_pending = sum(len(q) for q in client_queues.values())
            if total_pending == 0:
                continue
            
            batch = form_latency_batch()
            if batch:
                process_batch(batch)
            
        except Exception as e:
            print(f"Dispatcher error: {e}")
            time.sleep(0.01)  # Minimal sleep for latency
    
    if http_client:
        http_client.close()

@app.on_event("startup")
def start_dispatcher() -> None:
    global dispatcher_running
    dispatcher_running = True
    dispatcher_thread = Thread(target=dispatcher_worker, daemon=True)
    dispatcher_thread.start()

@app.on_event("shutdown")
def stop_dispatcher() -> None:
    global dispatcher_running
    dispatcher_running = False

@app.post("/proxy_classify")
def proxy_classify(req: ProxyRequest) -> ProxyResponse:
    """Latency-optimized proxy - minimizes response time"""
    client_id = determine_client_id(req.sequence)
    pending_req = PendingRequest(req.sequence, client_id)
    
    metrics['requests_arrived'][client_id] += 1
    
    with queue_lock:
        client_queues[client_id].append(pending_req)
    
    # Short timeout for latency optimization
    if pending_req.event.wait(timeout=2.0):
        return ProxyResponse(result=pending_req.result or "error")
    else:
        with queue_lock:
            if pending_req in client_queues[client_id]:
                client_queues[client_id].remove(pending_req)
        return ProxyResponse(result="timeout")

@app.get("/metrics")
def get_metrics() -> MetricsResponse:
    current_time = time.time()
    elapsed_time = current_time - metrics['start_time']
    total_completed = sum(metrics['requests_completed'].values())
    
    throughput = total_completed / elapsed_time if elapsed_time > 0 else 0.0
    avg_batch_size = sum(metrics['batch_sizes']) / len(metrics['batch_sizes']) if metrics['batch_sizes'] else 0.0
    
    return MetricsResponse(
        requests_arrived_per_client=dict(metrics['requests_arrived']),
        requests_completed_per_client=dict(metrics['requests_completed']),
        batch_sizes=metrics['batch_sizes'][-50:],
        throughput_rps=round(throughput, 2),
        total_requests=total_completed,
        average_batch_size=round(avg_batch_size, 2)
    )