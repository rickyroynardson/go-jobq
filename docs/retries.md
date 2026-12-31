# Retries

Each successful claim consumes one attempt, including redelivery after a crash. `max_attempts` defaults to 3: one initial delivery and two retries. Set it to 1 to disable retries.

`Nack` requires the current, unexpired claim token. It clears the claim and stores the worker's error message. Avoid secrets in that message because the next worker receives it as `last_error`.

- **Attempts remain:** `Nack` returns `QUEUED` and `next_run_at`. The delay starts at 5 seconds, doubles each time, and caps at 5 minutes.
- **Final attempt:** `Nack` returns `FAILED` without a retry time.
- **Worker crashes:** An expired claim is immediately eligible for redelivery if attempts remain. Each `Dequeue` also marks up to 100 expired final attempts in the requested queues as failed. Without polling, those jobs stay `running`.

After resolving the cause, use the [admin service](dead-letters.md) to inspect and retry a failed job with a fresh attempt budget.
