# Claim ownership

The job ID identifies the work. The claim token identifies one attempt. Every successful `Dequeue` returns a new token and a lease deadline, including when an expired job is reclaimed.

Only running jobs have a token and deadline. PostgreSQL enforces that both fields are set or cleared together. An expired job stays `running` until another worker claims it.

Stop old servers before migrating: they cannot assign tokens. Existing leases keep their deadlines, but old workers do not know the backfilled tokens. Their jobs can be reclaimed after expiry.
