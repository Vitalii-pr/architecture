"""
Performance testing client for facade-service.

Scenario 1: 10 clients, each sends 10K transactions of +1 to their OWN account.
             Expected: 10 accounts each with balance = 10_000.

Scenario 2: 10 clients, each sends 10K transactions of +1 to the SAME account.
             Expected: 1 account with balance = 100_000.

Usage:
    python perf_test.py [--scenario 1|2] [--clients 10] [--requests 10000]
                        [--facade-url http://localhost:8000]
"""

import argparse
import asyncio
import time
import httpx


async def send_transactions(
    client: httpx.AsyncClient,
    facade_url: str,
    user_id: str,
    amount: float,
    count: int,
) -> int:
    """Send `count` POST transactions for a given user. Returns number of successful requests."""
    success = 0
    for _ in range(count):
        try:
            resp = await client.post(
                f"{facade_url}/",
                json={"user_id": user_id, "amount": amount},
            )
            if resp.status_code == 200:
                success += 1
        except httpx.HTTPError:
            pass
    return success


def print_header(name: str, num_clients: int, requests_per_client: int):
    print(f"\n{'='*60}")
    print(f" {name}")
    print(f" Clients: {num_clients}, Requests per client: {requests_per_client}")
    print(f"{'='*60}\n")


def print_results(elapsed: float, total_expected: int, total_success: int):
    rps = total_success / elapsed if elapsed > 0 else 0
    print(f"Total time:       {elapsed:.2f}s")
    print(f"Requests sent:    {total_expected}")
    print(f"Requests success: {total_success}")
    print(f"Throughput:       {rps:.1f} req/s")


async def print_timing(facade_url: str, total_elapsed: float):
    async with httpx.AsyncClient(timeout=10) as c:
        timing_resp = await c.get(f"{facade_url}/timing")
        timing = timing_resp.json()

    counter_t = timing['counter_service']
    logging_t = timing['logging_service']

    print(f"\n--- Service timing breakdown ---")
    print(f"  counter-service:  {counter_t:.3f}s ")
    print(f"  logging-service:  {logging_t:.3f}s ")


async def reset_timing(facade_url: str):
    async with httpx.AsyncClient(timeout=10) as c:
        await c.post(f"{facade_url}/timing/reset")


async def run_scenario_1(
    facade_url: str,
    num_clients: int,
    requests_per_client: int,
):
    """Each client sends transactions to its own account."""
    print_header("Scenario 1 (separate accounts)", num_clients, requests_per_client)
    await reset_timing(facade_url)

    tasks = []
    async with httpx.AsyncClient(timeout=30) as client:
        for i in range(num_clients):
            user_id = f"user_{i}"
            tasks.append(
                send_transactions(client, facade_url, user_id, 1.0, requests_per_client)
            )

        start = time.perf_counter()
        results = await asyncio.gather(*tasks)
        elapsed = time.perf_counter() - start

    print_results(elapsed, num_clients * requests_per_client, sum(results))
    await print_timing(facade_url, elapsed)

    # Verify balances
    print("\n--- Balance verification ---")
    all_ok = True
    async with httpx.AsyncClient(timeout=10) as c:
        for i in range(num_clients):
            user_id = f"user_{i}"
            resp = await c.get(f"{facade_url}/user/{user_id}")
            data = resp.json()
            data = data.get("balance", "N/A")
            expected = requests_per_client
            status = "PASS" if float(data["balance"]) == float(expected) else "FAIL"
            if status == "FAIL":
                all_ok = False
            print(f" data={data}, expected={expected} [{status}]")

    print(f"\nOverall: {'PASS' if all_ok else 'FAIL'}\n")


async def run_scenario_2(
    facade_url: str,
    num_clients: int,
    requests_per_client: int,
):
    """All clients send transactions to the same account (user_0)."""
    print_header("Scenario 2 (shared account)", num_clients, requests_per_client)
    await reset_timing(facade_url)

    user_id = "user_x"

    tasks = []
    async with httpx.AsyncClient(timeout=30) as client:
        for _ in range(num_clients):
            tasks.append(
                send_transactions(client, facade_url, user_id, 1.0, requests_per_client)
            )

        start = time.perf_counter()
        results = await asyncio.gather(*tasks)
        elapsed = time.perf_counter() - start

    print_results(elapsed, num_clients * requests_per_client, sum(results))
    await print_timing(facade_url, elapsed)

    print("\n--- Balance verification ---")
    expected = num_clients * requests_per_client
    async with httpx.AsyncClient(timeout=10) as c:
        resp = await c.get(f"{facade_url}/user/{user_id}")
        data = resp.json()
        data = data.get("balance", "N/A")
        status = "PASS" if float(data["balance"]) == float(expected) else "FAIL"
        print(f" data={data}, expected={expected} [{status}]")

    print(f"\nOverall: {status}\n")


async def main():
    parser = argparse.ArgumentParser(description="Facade-service performance tester")
    parser.add_argument("--scenario", type=int, choices=[1, 2], default=None,
                        help="Run scenario 1, 2, or both (default: both)")
    parser.add_argument("--clients", type=int, default=10,
                        help="Number of concurrent clients (default: 10)")
    parser.add_argument("--requests", type=int, default=100,
                        help="Requests per client (default: 10000)")
    parser.add_argument("--facade-url", type=str, default="http://127.0.0.1:8000",
                        help="Facade service URL (default: http://127.0.0.1:8000)")
    args = parser.parse_args()

    scenarios = [args.scenario] if args.scenario else [1, 2]

    for s in scenarios:
        if s == 1:
            await run_scenario_1(args.facade_url, args.clients, args.requests)
        else:
            await run_scenario_2(args.facade_url, args.clients, args.requests)


if __name__ == "__main__":
    asyncio.run(main())
