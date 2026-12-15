# Upgrade 0.3.13

## Portfolio Stop Risk — UNKNOWN fix

The risk monitor now retrieves the detailed OANDA Trade record for each open trade to resolve its attached broker-side stop loss. This is necessary because the `openTrades` endpoint returns a TradeSummary, which can omit the nested dependent stop order data.

It also recognizes break-even and profit-protecting stop placement as valid; the modeled adverse stop distance is zero for those positions. It does not assume a missing stop is safe: if no stop can be verified, or currency conversion fails, new entries remain blocked.

## Safety

- This patch does not remove entry gating.
- It does not invent stop prices from the dashboard or local database.
- Actual broker-side stop orders remain the protection for existing positions.
- Gap/slippage risk can exceed the modeled stop-distance estimate.
- Build/test status: not run in this environment (Cargo unavailable).
