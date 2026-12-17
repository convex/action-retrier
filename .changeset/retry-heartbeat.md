---
"@convex-dev/action-retrier": patch
---

Keep checking retries after an attempt ends without reporting its result. If
another attempt ends the same way, the run can now finish instead of staying in
progress indefinitely (#107).
