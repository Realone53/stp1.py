"""QSE — Institutional-grade Binance USDT-M Futures 5m Quant Signal Engine.

The package is organised in layers:

* ``qse.exchange``   — REST / WebSocket connectivity, rate limiting, circuit breakers.
* ``qse.data``       — normalised market data containers (bars, trade flow, order book).
* ``qse.analysis``   — independent analysis engines (structure, liquidity, order flow, ...).
* ``qse.strategy``   — LONG and SHORT strategy engines that turn analysis into setups.
* ``qse.planning``   — entry / stop / take-profit / risk engines that build trade plans.
* ``qse.scoring``    — explainable quality scoring, fatal gates, adaptive thresholds.
* ``qse.core``       — the shared signal pipeline (used by live AND backtest) and the live app.
* ``qse.signals``    — signal state machine, lifecycle tracking, portfolio controls.
* ``qse.notify``     — Telegram delivery.
* ``qse.storage``    — SQLite persistence.
* ``qse.backtest``   — historical replay, fill model, walk-forward validation.
* ``qse.analytics``  — performance metrics and reports.
* ``qse.learning``   — calibration models, drift detection, versioning and rollback.
* ``qse.monitoring`` — health monitoring.

The engine only produces *signals*. It never places orders on the exchange.
"""

__version__ = "1.0.0"
