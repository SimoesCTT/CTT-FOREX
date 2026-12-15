# Upgrade 0.3.12

This update improves recovery from transient OANDA candle REST outages, especially HTTP 504 Gateway Timeout.

- Candle request timeout: 30 seconds; TCP connect timeout: 8 seconds.
- Candle request retries: 5 attempts for HTTP 408, 429, 5xx and network/timeout errors, with exponential backoff and numeric `Retry-After` support capped at 120 seconds.
- Engine cycle retry backoff: escalates from 5 seconds to 120 seconds on consecutive failed cycles and resets on a successful cycle. The former extra fixed 30-second sleep is skipped on failed cycles.
- Safety is unchanged: any failed cycle disarms execution. A cycle must successfully refresh and reconcile its account/market data before execution is eligible to return according to existing controls.
- Residual AI collection/validation criteria remain intentionally unchanged. The current independent sample count is persisted, so restarting the engine does not restart the learning sample count. Training/activation is still conditional on chronological holdout quality gates.
