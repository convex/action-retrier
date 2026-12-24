---
"@convex-dev/action-retrier": patch
---

Fix off-by-one exponent in retry backoff calculation so the first retry waits
`initialBackoffMs` (before jitter) instead of `initialBackoffMs * base`. (#100)
