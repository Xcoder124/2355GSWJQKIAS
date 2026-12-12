# AUTH-03B-R1.4 — isolated Worker comparison

Upload these files to a NEW private GitHub repository, not E-Boto. Add repository Actions secrets CLOUDFLARE_API_TOKEN (Worker deployment permissions), CLOUDFLARE_ACCOUNT_ID and BENCH_KEY (random strong secret, at least 32 characters). Run Actions > Deploy isolated benchmark > Run workflow. No local Wrangler installation. Verify the deployed Worker URL starts with eboto-auth-storage-bench. Do not enable request-header logging. Only use the old approved database if it is truly unused and backed up. Do not change Firebase rules.

In Cloud Shell generate a fresh OAuth token with appropriate RTDB permissions. In local CMD in this folder:

```cmd
set "BENCH_WORKER_URL=https://eboto-auth-storage-bench.YOUR_SUBDOMAIN.workers.dev"
set "BENCH_KEY=YOUR_PRIVATE_BENCH_SECRET"
set "RTDB_ACCESS_TOKEN=YOUR_FRESH_TOKEN"
set COUNT=50
set CONCURRENCY=5
node run.mjs
```

Repeat with COUNT=100 and COUNT=1000. Clear both secrets with `set RTDB_ACCESS_TOKEN=` and `set BENCH_KEY=`. Disable/delete the benchmark Worker after testing. Never share secrets or raw request headers. Send worker-50.json, worker-100.json, worker-1000.json. A failed run saves partial results; do not treat it as a pass. Each run is split into five-operation batches to reduce subrequest pressure; effective concurrency is capped at five, even if requested higher. Alternate backend order. Each batch has its own shared-account contention test. 1000 operations requires 400 Worker calls; start with 50. Free-tier limits may still be reached during conflict retries. Stop if errors occur. Cleanup is attempted after all batch operations settle; interrupted requests may leave synthetic data under authStorageBench/<run UUID> or isolated DO storage. Never delete the entire database.

Both adapters execute the same transition from the prior kit: five failures, rolling 15-minute expiry, 10-minute lock, success clears unlocked state. RTDB uses GET/ETag + conditional PUT; DO uses storage.transaction. Both time an independent read and a complete successful state transition, and verify five concurrent failures followed by denied success. DO internal retry counts are unavailable. Results contain per-batch latency statistics, not pooled percentiles; do not average percentiles. Worker performance.now() has platform-specific clock semantics; compare observed I/O latency, not CPU timing. Fresh keys measure first-touch behavior, not warmed account throughput. Request counts are adapter calls including cleanup, not equivalent billing units. RTDB JSON payload excludes protocol overhead. No production rate limiter, CAPTCHA, voter lookup, session or Firestore operations are exercised. This is a storage comparison, not full auth security validation. Offline tests use mocks, not actual Cloudflare runtime. No deployment or live requests were performed by the author.
