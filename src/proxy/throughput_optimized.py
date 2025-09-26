from fastapi import FastAPI
from pydantic import BaseModel
from typing import Dict, List, Optional, Deque
import httpx
import time
from collections import deque, defaultdict
from threading import Lock, Event, Thread
import random

CLASSIFICATION_SERVER_URL = "http://localhost:8001/classify"

# Aggressive throughput optimization parameters
MAX_BATCH_SIZE = 5
T_MAX_WAIT_MS = 200  # Higher wait tolerance for better batching
T_COALESCE_MS = 25   # Longer coalescing window
MIN_BATCH_SIZE = 3   # Prefer larger batches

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

# Simplified queueing - single global queue for maximum batching efficiency
request_queue: Deque[PendingRequest] = deque()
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

def form_throughput_batch() -> List[PendingRequest]:
    """Throughput-optimized batching: pack as many requests as possible"""
    batch = []
    current_time = time.time()
    
    with queue_lock:
        # Wait for minimum batch size or timeout
        available_requests = list(request_queue)
        
        if len(available_requests) < MIN_BATCH_SIZE:
            # Check if any request has waited too long
            for req in available_requests:
                if (current_time - req.arrival_time) * 1000 > T_MAX_WAIT_MS:
                    # Process whatever we have if timeout exceeded
                    break
            else:
                return []  # Wait for more requests
        
        # Greedy batching - longest request first, then pack as many as possible
        available_requests.sort(key=lambda r: len(r.sequence), reverse=True)
        
        # Take up to MAX_BATCH_SIZE requests
        for i, req in enumerate(available_requests[:MAX_BATCH_SIZE]):
            request_queue.remove(req)
            batch.append(req)
    
    return batch

def process_batch(batch: List[PendingRequest]) -> None:
    global http_client
    
    if not batch or not http_client:
        return
    
    sequences = [req.sequence for req in batch]
    base_delay = 0.05
    max_retries = 3  # Fewer retries for throughput
    
    for attempt in range(max_retries):
        try:
            classification_request = {"sequences": sequences}
            response = http_client.post(CLASSIFICATION_SERVER_URL, json=classification_request, timeout=15.0)
            
            if response.status_code == 200:
                data = response.json()
                results = data["results"]
                
                for i, req in enumerate(batch):
                    req.result = results[i]
                    req.event.set()
                    metrics['requests_completed'][req.client_id] += 1
                
                metrics['batch_sizes'].append(len(batch))
                return
                
            elif response.status_code == 429:
                delay = base_delay * (2 ** attempt) + random.uniform(0, 0.1)
                time.sleep(min(delay, 1.0))
            else:
                response.raise_for_status()
                
        except Exception as e:
            if attempt == max_retries - 1:
                for req in batch:
                    req.result = "error"
                    req.event.set()
            else:
                delay = base_delay * (2 ** attempt) + random.uniform(0, 0.1)
                time.sleep(min(delay, 1.0))

def dispatcher_worker() -> None:
    global dispatcher_running, http_client
    
    http_client = httpx.Client()
    
    while dispatcher_running:
        try:
            time.sleep(T_COALESCE_MS / 1000.0)
            
            if len(request_queue) == 0:
                continue
            
            batch = form_throughput_batch()
            if batch:
                process_batch(batch)
            
        except Exception as e:
            print(f"Dispatcher error: {e}")
            time.sleep(0.1)
    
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
    """Throughput-optimized proxy - maximizes batching efficiency"""
    client_id = determine_client_id(req.sequence)
    pending_req = PendingRequest(req.sequence, client_id)
    
    metrics['requests_arrived'][client_id] += 1
    
    with queue_lock:
        request_queue.append(pending_req)
    
    # Longer timeout for throughput optimization
    if pending_req.event.wait(timeout=8.0):
        return ProxyResponse(result=pending_req.result or "error")
    else:
        with queue_lock:
            if pending_req in request_queue:
                request_queue.remove(pending_req)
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