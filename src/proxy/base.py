from fastapi import FastAPI
from pydantic import BaseModel
from typing import Dict, List, Optional, Deque
import httpx
import time
from collections import deque, defaultdict
from threading import Lock, Event, Thread
import random

CLASSIFICATION_SERVER_URL = "http://localhost:8001/classify"

MAX_BATCH_SIZE = 5
T_MAX_WAIT_MS = 50
T_COALESCE_MS = 5
MIN_BATCH_SIZE = 1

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

client_queues: Dict[str, Deque[PendingRequest]] = {
    'a': deque(),
    'b': deque()
}
client_deficits = {'a': 0, 'b': 0}
client_weights = {'a': 55, 'b': 45}
QUANTUM_SIZE = 2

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

def select_drr_client() -> Optional[str]:
    global client_deficits, client_weights
    
    for client_id in ['a', 'b']:
        client_deficits[client_id] += client_weights[client_id] * QUANTUM_SIZE
    
    best_client = None
    best_deficit = -1
    
    for client_id in ['a', 'b']:
        if client_queues[client_id] and client_deficits[client_id] > best_deficit:
            best_client = client_id
            best_deficit = client_deficits[client_id]
    
    return best_client

def form_optimal_batch() -> List[PendingRequest]:
    batch = []
    current_time = time.time()
    
    with queue_lock:
        for client_id in ['a', 'b']:
            queue = client_queues[client_id]
            expired = []
            for req in list(queue):
                if (current_time - req.arrival_time) * 1000 > T_MAX_WAIT_MS:
                    expired.append(req)
            
            if expired:
                for req in expired:
                    if req in queue:
                        queue.remove(req)
                        batch.append(req)
                        client_deficits[req.client_id] = max(0, client_deficits[req.client_id] - 1)
                return batch[:MAX_BATCH_SIZE]
        
        selected_client = select_drr_client()
        if not selected_client:
            return []
        
        anchor_req = None
        anchor_len = -1
        
        for req in client_queues[selected_client]:
            if len(req.sequence) > anchor_len:
                anchor_req = req
                anchor_len = len(req.sequence)
        
        if anchor_req:
            batch.append(anchor_req)
            client_queues[selected_client].remove(anchor_req)
            client_deficits[selected_client] = max(0, client_deficits[selected_client] - 1)
            
            all_eligible = []
            for client_id in ['a', 'b']:
                for req in list(client_queues[client_id]):
                    if len(req.sequence) <= anchor_len:
                        all_eligible.append(req)
            
            all_eligible.sort(key=lambda r: len(r.sequence))
            
            batch_slots = min(len(all_eligible), MAX_BATCH_SIZE - 1)
            for req in all_eligible[:batch_slots]:
                client_queues[req.client_id].remove(req)
                batch.append(req)
                client_deficits[req.client_id] = max(0, client_deficits[req.client_id] - 1)
    
    return batch

def process_batch(batch: List[PendingRequest]) -> None:
    global http_client
    
    if not batch or not http_client:
        return
    
    sequences = [req.sequence for req in batch]
    base_delay = 0.05
    max_retries = 5
    
    for attempt in range(max_retries):
        try:
            classification_request = {"sequences": sequences}
            response = http_client.post(CLASSIFICATION_SERVER_URL, json=classification_request, timeout=10.0)
            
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
                delay = min(delay, 0.5)
                time.sleep(delay)
            else:
                response.raise_for_status()
                
        except Exception as e:
            if attempt == max_retries - 1:
                for req in batch:
                    req.result = "error"
                    req.event.set()
            else:
                delay = base_delay * (2 ** attempt) + random.uniform(0, 0.1)
                time.sleep(min(delay, 0.5))

def dispatcher_worker() -> None:
    global dispatcher_running, http_client
    
    http_client = httpx.Client()
    
    while dispatcher_running:
        try:
            time.sleep(T_COALESCE_MS / 1000.0)
            
            total_pending = sum(len(q) for q in client_queues.values())
            if total_pending == 0:
                continue
            
            batch = form_optimal_batch()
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
    client_id = determine_client_id(req.sequence)
    pending_req = PendingRequest(req.sequence, client_id)
    
    metrics['requests_arrived'][client_id] += 1
    
    with queue_lock:
        client_queues[client_id].append(pending_req)
    
    if pending_req.event.wait(timeout=5.0):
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
