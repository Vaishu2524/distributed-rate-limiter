\# Distributed Rate Limiter



A rate limiter built with C++ and Redis, implementing the Token Bucket algorithm with atomic Redis Lua scripting, and a multi-threaded load test client to verify correctness under concurrency.



\## What This Is



This project implements a rate limiter that can be shared safely across multiple application instances — the kind of component that sits in front of an API to prevent any single client from overwhelming a service. State (how many "tokens" each client has left) lives in Redis rather than in-process memory, so multiple servers checking the same client's limit will all see a consistent, correct answer.



\## Key Features



\- \*\*Token Bucket algorithm\*\*: each client gets a bucket of tokens (burst capacity) that refills at a fixed rate over time. A request is allowed only if a token is available.

\- \*\*Atomic rate-limit checks via Redis Lua scripting\*\*: the check-and-decrement logic runs as a single Lua script executed with Redis's `EVAL` command. Redis executes Lua scripts atomically, which is what makes this correct under concurrency — doing a separate `GET`, compute-in-C++, `SET` sequence would have a race condition, where two concurrent requests could both read the same token count and both get allowed when only one should have been.

\- \*\*Multi-threaded load test client\*\*: simulates multiple clients hammering the rate limiter concurrently, each with its own Redis connection (since `redisContext` isn't safe to share across threads), and reports allowed/denied counts and throughput.



\## How It Works



1\. Each client's bucket state (`tokens`, `last\_refill` timestamp) is stored as a Redis hash, keyed by client ID.

2\. On each request, the C++ client calls `EVAL` with the rate-limiting Lua script, passing bucket capacity, refill rate, current time, and tokens requested.

3\. The script computes how many tokens should have refilled since the last check, caps at capacity, and either allows the request (decrementing tokens) or denies it — all inside Redis, atomically.

4\. The load test spawns several threads, each simulating a different client sending a burst of requests, and aggregates results.



\## Build \& Run



Requires Redis and the hiredis C client library (Linux/WSL).



```bash

sudo apt install redis-server libhiredis-dev -y

sudo service redis-server start



g++ -std=c++17 -O2 rate\_limiter.cpp -o rate\_limiter -lhiredis -lpthread

./rate\_limiter

```



\### Sample Output

```

\[client\_1] request 1 ALLOWED (tokens left: 9)

\[client\_2] request 1 ALLOWED (tokens left: 9)

...

\[client\_1] request 15 DENIED (rate limit exceeded)



===== Load Test Summary =====

Total requests: 60

Allowed: 36

Denied: 24

Elapsed time: 0.625327 sec

Throughput: 95.9498 req/sec

```



\## Design Decisions



\- \*\*Why Redis Lua scripting instead of plain GET/SET from C++?\*\* A naive implementation would read the current token count, compute the new value in application code, then write it back — three separate round trips. Under concurrency, two requests could interleave between the read and the write, both seeing the same "have tokens" state and both being incorrectly allowed. Running the whole check-and-decrement as one Lua script means Redis executes it as a single atomic operation, closing that race condition entirely — this is the standard approach used in production rate limiters.

\- \*\*Why a separate Redis connection per thread?\*\* `redisContext` (hiredis's connection object) is not thread-safe. Sharing one connection across threads would cause corrupted reads/writes when multiple threads send commands concurrently.

\- \*\*Why Token Bucket over a simple fixed-window counter?\*\* Token bucket allows short bursts up to the bucket capacity while still enforcing a steady-state average rate, which better matches real traffic patterns than a hard per-window cutoff (which can unfairly reject a burst right at a window boundary).



\## Known Limitations



\- This is a library-level rate limiter with a load-test harness, not a full HTTP/API gateway — it doesn't yet sit in front of a real network server.

\- Console output from concurrent threads can interleave visually (a cosmetic issue from unsynchronized `std::cout`, not a correctness issue).

\- Fixed 3-client, single-machine simulation; hasn't been tested against a real multi-instance deployment.



\## Possible Future Improvements



\- Wrap this in an actual HTTP/gRPC server so it can gate real API requests.

\- Add a sliding-window log algorithm as an alternative strategy and compare trade-offs.

\- Run the load test across multiple separate machines/processes to demonstrate true distributed correctness (not just multiple threads on one machine).

