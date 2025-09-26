import asyncio
import httpx
import time

async def test_edge_cases():
    print("Testing edge cases...")
    
    async with httpx.AsyncClient() as client:
        test_cases = [
            # Test different sequence lengths and edge cases
            {"name": "Empty string", "sequence": ""},
            {"name": "Single char", "sequence": "a"},
            {"name": "Normal short", "sequence": "hello"},
            {"name": "Medium length", "sequence": "a" * 20},
            {"name": "Long but manageable", "sequence": "b" * 50},
            {"name": "Very long (will timeout)", "sequence": "c" * 150},
            {"name": "Unicode", "sequence": "héllo wörld 🌟"},
            {"name": "Special chars", "sequence": "!@#$%^&*()"},
            {"name": "Numbers only", "sequence": "123456789"},
            {"name": "Mixed", "sequence": "Code123_test"}
        ]
        
        for test_case in test_cases:
            print(f"\nTesting: {test_case['name']}")
            try:
                start_time = time.time()
                response = await client.post(
                    "http://localhost:8000/proxy_classify",
                    json={"sequence": test_case["sequence"]},
                    timeout=10.0
                )
                elapsed = time.time() - start_time
                
                if response.status_code == 200:
                    result = response.json()
                    print(f"  ✅ Success: {result['result']} (took {elapsed:.2f}s)")
                else:
                    print(f"  ❌ HTTP {response.status_code}: {response.text}")
                    
            except asyncio.TimeoutError:
                elapsed = time.time() - start_time
                print(f"  ⏱️  Timeout after {elapsed:.2f}s")
            except Exception as e:
                elapsed = time.time() - start_time
                print(f"  💥 Error after {elapsed:.2f}s: {e}")

async def test_malformed_requests():
    print("\n\nTesting malformed requests...")
    
    async with httpx.AsyncClient() as client:
        malformed_tests = [
            {"name": "Missing sequence field", "data": {}},
            {"name": "Null sequence", "data": {"sequence": None}},
            {"name": "Invalid JSON structure", "data": {"wrong_field": "value"}},
            {"name": "List instead of string", "data": {"sequence": ["a", "b"]}},
            {"name": "Number instead of string", "data": {"sequence": 12345}}
        ]
        
        for test in malformed_tests:
            print(f"\nTesting: {test['name']}")
            try:
                response = await client.post(
                    "http://localhost:8000/proxy_classify",
                    json=test["data"],
                    timeout=5.0
                )
                print(f"  Status: {response.status_code}")
                if response.status_code != 200:
                    print(f"  Response: {response.text[:200]}")
                else:
                    print(f"  Unexpected success: {response.json()}")
            except Exception as e:
                print(f"  Exception: {e}")

async def test_stress_concurrent():
    print("\n\nTesting stress with many concurrent requests...")
    
    async with httpx.AsyncClient() as client:
        # Send 10 concurrent requests
        tasks = []
        start_time = time.time()
        
        for i in range(10):
            sequence = f"stress_test_{i}_{'a' * (i % 5 + 1)}"  # Varying lengths
            task = client.post(
                "http://localhost:8000/proxy_classify",
                json={"sequence": sequence},
                timeout=15.0
            )
            tasks.append(task)
        
        responses = await asyncio.gather(*tasks, return_exceptions=True)
        elapsed = time.time() - start_time
        
        success_count = 0
        timeout_count = 0
        error_count = 0
        
        for i, resp in enumerate(responses):
            if isinstance(resp, httpx.Response) and resp.status_code == 200:
                success_count += 1
            elif isinstance(resp, (asyncio.TimeoutError, httpx.TimeoutException)):
                timeout_count += 1
            else:
                error_count += 1
                
        print(f"Concurrent stress test results:")
        print(f"  Total time: {elapsed:.2f}s")
        print(f"  Success: {success_count}/10")
        print(f"  Timeouts: {timeout_count}/10") 
        print(f"  Errors: {error_count}/10")

async def main():
    print("=== EDGE CASE AND STRESS TESTING ===")
    
    await test_edge_cases()
    await test_malformed_requests()
    await test_stress_concurrent()
    
    # Get final metrics
    print("\n=== FINAL METRICS ===")
    try:
        async with httpx.AsyncClient() as client:
            resp = await client.get("http://localhost:8000/metrics")
            if resp.status_code == 200:
                metrics = resp.json()
                print(f"Total requests processed: {metrics.get('total_requests', 'N/A')}")
                print(f"Average batch size: {metrics.get('average_batch_size', 'N/A')}")
                print(f"Throughput: {metrics.get('throughput_rps', 'N/A')} RPS")
                print(f"Recent batch sizes: {metrics.get('batch_sizes', [])[-10:]}")  # Last 10
    except Exception as e:
        print(f"Could not retrieve metrics: {e}")

if __name__ == "__main__":
    asyncio.run(main())