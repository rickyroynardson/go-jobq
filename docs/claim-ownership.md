# Claim ownership

The job ID identifies the work. The claim token identifies one attempt. Every successful `Dequeue` returns a new token and a lease deadline, including when an expired job is reclaimed.

Only running jobs have a token and deadline. PostgreSQL enforces that both fields are set or cleared together. After expiry, a [dequeue](retries.md) can reclaim the job or mark it failed.

The claim-token migration assumes no existing running jobs. It does not backfill tokens for older claims.
