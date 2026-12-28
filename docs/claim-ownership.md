# Claim ownership

The job ID identifies the work. The claim token identifies one attempt. Every successful `Dequeue` returns a new token and a lease deadline, including when an expired job is reclaimed.

Only running jobs have a token and deadline. PostgreSQL enforces that both fields are set or cleared together. After expiry, a [dequeue](retries.md) can reclaim the job or mark it failed.

## Heartbeat

While processing a long job, send `Heartbeat` with the job ID and claim token before the lease expires. For a 60-second lease, try every 20 seconds.

`lease_seconds` defaults to the server's configured duration. PostgreSQL returns the later of the existing deadline and its current time plus that duration. Renewal keeps the same token and attempt count.

`FailedPrecondition` means the worker has lost ownership. Stop processing if possible and discard the token. A heartbeat cannot revive an expired or completed claim.

The claim-token migration assumes no existing running jobs. It does not backfill tokens for older claims.
