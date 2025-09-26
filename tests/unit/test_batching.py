import asyncio
import httpx
import time

async def test_single_requests():
    """Test individual single requests to see if they get batched"""
    print("Testing single string requests...")
    async with httpx.AsyncClient() as client:
        # Send several requests in quick succession to trigger batching
        tasks = []
        start_time = time.time()
        
        # Mix of client A and client B type requests
        test_requests = [
            "a1",
            "a12", 
            "a123",
            "b1234567890",
            "b12345678901234567890",
            "a1234",
            "b123456789012345"
        ]
        
        for seq in test_requests:
            task = asyncio.create_task(
                client.post("http://localhost:8000/proxy_classify", 
                           json={"sequence": seq}, timeout=10.0)
            )
            tasks.append(task)
            # Small delay to see batching behavior
            await asyncio.sleep(0.01)
        
        responses = await asyncio.gather(*tasks, return_exceptions=True)
        end_time = time.time()
        
        print(f"Sent {len(test_requests)} requests in {end_time - start_time:.2f}s")
        
        success_count = 0
        for i, resp in enumerate(responses):
            if isinstance(resp, httpx.Response) and resp.status_code == 200:
                result = resp.json()
                print(f"Request {i+1} ({test_requests[i]}): {result['result']}")
                success_count += 1
            else:
                print(f"Request {i+1} failed: {resp}")
        
        print(f"Successful requests: {success_count}/{len(test_requests)}")
        return success_count

async def test_concurrent_requests():
    """Test truly concurrent requests"""
    print("\nTesting concurrent requests...")
    async with httpx.AsyncClient() as client:
        start_time = time.time()
        
        # Send requests simultaneously
        tasks = [
            client.post("http://localhost:8000/proxy_classify", 
                       json={"sequence": "a_concurrent_1"}, timeout=10.0),
            client.post("http://localhost:8000/proxy_classify", 
                       json={"sequence": "a_concurrent_2"}, timeout=10.0),
            client.post("http://localhost:8000/proxy_classify", 
                       json={"sequence": "b_concurrent_long_string_3"}, timeout=10.0),
            client.post("http://localhost:8000/proxy_classify", 
                       json={"sequence": "a_concurrent_4"}, timeout=10.0),
            client.post("http://localhost:8000/proxy_classify", 
                       json={"sequence": "b_concurrent_very_long_string_5"}, timeout=10.0),
        ]
        
        responses = await asyncio.gather(*tasks, return_exceptions=True)
        end_time = time.time()
        
        print(f"Concurrent requests completed in {end_time - start_time:.2f}s")
        
        success_count = 0
        for i, resp in enumerate(responses):
            if isinstance(resp, httpx.Response) and resp.status_code == 200:
                result = resp.json()
                print(f"Concurrent request {i+1}: {result['result']}")
                success_count += 1
            else:
                print(f"Concurrent request {i+1} failed: {resp}")
        
        return success_count

async def main():
    print("=== Testing Batching Behavior ===")
    
    # Get baseline metrics
    async with httpx.AsyncClient() as client:
        resp = await client.get("http://localhost:8000/metrics")
        if resp.status_code == 200:
            baseline = resp.json()
            print(f"Baseline metrics: {baseline}")
    
    # Test single requests
    single_success = await test_single_requests()
    
    # Wait a moment
    await asyncio.sleep(1)
    
    # Test concurrent requests
    concurrent_success = await test_concurrent_requests()
    
    # Get final metrics
    await asyncio.sleep(1)
    async with httpx.AsyncClient() as client:
        resp = await client.get("http://localhost:8000/metrics")
        if resp.status_code == 200:
            final = resp.json()
            print(f"\nFinal metrics: {final}")
            
            if 'batch_sizes' in final:
                batch_sizes = final['batch_sizes']
                print(f"Recent batch sizes: {batch_sizes}")
                if batch_sizes:
                    avg_batch = sum(batch_sizes) / len(batch_sizes)
                    max_batch = max(batch_sizes)
                    print(f"Average batch size: {avg_batch:.2f}, Max batch size: {max_batch}")
                    
                    # Check if batching is working
                    if max_batch > 1:
                        print("✅ BATCHING IS WORKING!")
                    else:
                        print("⚠️  No batching detected - all requests processed individually")

if __name__ == "__main__":
    asyncio.run(main())