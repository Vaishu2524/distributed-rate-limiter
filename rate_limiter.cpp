#include <hiredis/hiredis.h>
#include <iostream>
#include <thread>
#include <vector>
#include <atomic>
#include <chrono>
#include <string>

// ---- Token bucket configuration ----
const double BUCKET_CAPACITY = 10.0;   // max tokens a client can hold (burst allowance)
const double REFILL_RATE = 5.0;        // tokens added per second

// ---- Atomic check-and-decrement Lua script ----
// Runs entirely inside Redis, which executes Lua scripts atomically.
// This is what makes the rate limiter correct across multiple concurrent
// clients/instances -- without this, a plain "read tokens, decide, write
// tokens" sequence done in C++ would have a race condition: two requests
// could both read the same token count and both get allowed when only
// one should have been.
const char* RATE_LIMIT_SCRIPT = R"(
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])

local bucket = redis.call("HMGET", key, "tokens", "last_refill")
local tokens = tonumber(bucket[1])
local last_refill = tonumber(bucket[2])

if tokens == nil then
    tokens = capacity
    last_refill = now
end

local delta = now - last_refill
if delta < 0 then delta = 0 end
local refill = delta * refill_rate
tokens = tokens + refill
if tokens > capacity then tokens = capacity end

local allowed = 0
if tokens >= requested then
    tokens = tokens - requested
    allowed = 1
end

redis.call("HMSET", key, "tokens", tostring(tokens), "last_refill", tostring(now))
redis.call("EXPIRE", key, 3600)

return {allowed, tostring(tokens)}
)";

struct RateLimitResult {
    bool allowed;
    double remainingTokens;
};

// Checks and consumes one token for a given client, via the atomic Lua script.
RateLimitResult checkRateLimit(redisContext* ctx, const std::string& clientId) {
    double now = std::chrono::duration<double>(
        std::chrono::system_clock::now().time_since_epoch()).count();

    redisReply* reply = (redisReply*) redisCommand(
        ctx, "EVAL %s 1 %s %f %f %f %f",
        RATE_LIMIT_SCRIPT,
        clientId.c_str(),
        BUCKET_CAPACITY,
        REFILL_RATE,
        now,
        1.0
    );

    RateLimitResult result{false, 0.0};

    if (reply == nullptr) {
        std::cerr << "Redis command failed for client " << clientId << std::endl;
        return result;
    }

    if (reply->type == REDIS_REPLY_ARRAY && reply->elements == 2) {
        result.allowed = (reply->element[0]->integer == 1);
        result.remainingTokens = std::stod(reply->element[1]->str);
    }

    freeReplyObject(reply);
    return result;
}

// ---- Load test metrics ----
std::atomic<int> totalRequests{0};
std::atomic<int> allowedRequests{0};
std::atomic<int> deniedRequests{0};

// Simulates one client hammering the rate limiter with requests.
void clientWorker(const std::string& clientId, int numRequests) {
    // Each thread needs its own Redis connection -- redisContext is not
    // safe to share across threads.
    redisContext* ctx = redisConnect("127.0.0.1", 6379);
    if (ctx == nullptr || ctx->err) {
        std::cerr << "Redis connection failed for " << clientId << std::endl;
        return;
    }

    for (int i = 0; i < numRequests; i++) {
        RateLimitResult result = checkRateLimit(ctx, clientId);
        totalRequests++;

        if (result.allowed) {
            allowedRequests++;
            std::cout << "[" << clientId << "] request " << (i + 1)
                      << " ALLOWED (tokens left: " << result.remainingTokens << ")" << std::endl;
        } else {
            deniedRequests++;
            std::cout << "[" << clientId << "] request " << (i + 1)
                      << " DENIED (rate limit exceeded)" << std::endl;
        }

        std::this_thread::sleep_for(std::chrono::milliseconds(30));
    }

    redisFree(ctx);
}

int main() {
    const int NUM_CLIENTS = 3;
    const int REQUESTS_PER_CLIENT = 20;

    std::vector<std::thread> threads;
    auto start = std::chrono::steady_clock::now();

    for (int i = 0; i < NUM_CLIENTS; i++) {
        std::string clientId = "client_" + std::to_string(i + 1);
        threads.emplace_back(clientWorker, clientId, REQUESTS_PER_CLIENT);
    }

    for (auto& t : threads) {
        t.join();
    }

    auto end = std::chrono::steady_clock::now();
    double elapsedSec = std::chrono::duration<double>(end - start).count();

    std::cout << "\n===== Load Test Summary =====" << std::endl;
    std::cout << "Total requests: " << totalRequests << std::endl;
    std::cout << "Allowed: " << allowedRequests << std::endl;
    std::cout << "Denied: " << deniedRequests << std::endl;
    std::cout << "Elapsed time: " << elapsedSec << " sec" << std::endl;
    std::cout << "Throughput: " << (totalRequests / elapsedSec) << " req/sec" << std::endl;

    return 0;
}