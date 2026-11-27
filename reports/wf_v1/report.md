# QSE Backtest & Walk-Forward Report

> All numbers are measured on historical Binance USDT-M data (data.binance.vision) with fees, slippage, funding, trade-through limit fills and conservative intra-bar ordering. Past performance does not guarantee future results.

## Setup

- **period**: 2026-10-01 .. 2026-11-25
- **symbols (pool)**: 1000PEPEUSDT, AKEUSDT, ARBUSDT, BNBUSDT, BTCUSDT, BZUSDT, CLUSDT, DOGEUSDT, ENAUSDT, ETHUSDT, HYPEUSDT, KORUUSDT, LSKUSDT, MUUSDT, NEARUSDT, QNTUSDT, SKHYNIXUSDT, SKHYUSDT, SNDKUSDT, SNXXUSDT, SOLUSDT, SOXLUSDT, SPCXUSDT, SUIUSDT, UNIUSDT, WLDUSDT, XAGUSDT, XAUUSDT, XRPUSDT, ZECUSDT
- **candidates recorded (score >= floor)**: 85586
- **published**: 52788
- **filled**: 34529
- **fees**: maker 0.020% / taker 0.050%
- **limit fill model**: trade-through >= 1 tick / 0.5 bps
- **intra-bar ordering**: 1m bars; ambiguous bars simulated both ways, worse outcome kept
- **order-flow data**: kline taker-buy volume (REAL_BAR); no tick/L2 history in this backtest
- **phase-1 seconds**: 0.0
- **default tradable threshold (B)**: 60.0

## Out-of-sample (walk-forward) — the honest estimate

| key | signals | filled | fill_rate | win_rate | loss_rate | profit_factor | expectancy_r | net_r | net_pnl_pct | max_drawdown_r |
|---|---|---|---|---|---|---|---|---|---|---|
| OOS (all folds) | 431 | 265 | 0.615 | 0.317 | 0.683 | 0.695 | -0.169 | -44.781 | -44.781 | 55.336 |


Bootstrap 95% CI of OOS expectancy: [-0.290, -0.041] R per filled trade (n=265).


### Deployed live policy, out-of-sample

Configured tradable threshold + calibrated EV gate (only in folds whose model passed the leakage-free inner validation), no parameter search:

| key | signals | filled | fill_rate | win_rate | loss_rate | profit_factor | expectancy_r | net_r | net_pnl_pct | max_drawdown_r |
|---|---|---|---|---|---|---|---|---|---|---|
| policy OOS | 1494 | 969 | 0.649 | 0.368 | 0.632 | 0.720 | -0.143 | -138.735 | -138.735 | 150.395 |


Bootstrap 95% CI: [-0.205, -0.080] R per filled trade (n=969).


### Folds

| train | test | params | IS n | IS exp R | OOS n | OOS exp R | OOS PF | policy n | policy exp R | model used | model OOS brier (model/prior) | model OOS AUC |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2026-10-01..2026-10-10 | 2026-10-11..2026-10-15 | {'score_threshold': 70.0, 'min_rr': 0.9, 'ev_gate_model': False} | 40 | 0.119 | 26 | 0.168 | 1.345 | 145 | 0.023 | False | 0.237/0.231 | 0.597 |
| 2026-10-06..2026-10-15 | 2026-10-16..2026-10-20 | {'score_threshold': 66.0, 'min_rr': 0.65, 'ev_gate_model': False} | 144 | 0.011 | 53 | -0.252 | 0.524 | 112 | -0.156 | False | 0.238/0.231 | 0.567 |
| 2026-10-11..2026-10-20 | 2026-10-21..2026-10-25 | {'score_threshold': 70.0, 'min_rr': 0.9, 'ev_gate_model': False} | 36 | 0.024 | 18 | -0.212 | 0.645 | 136 | -0.095 | False | 0.233/0.232 | 0.600 |
| 2026-10-16..2026-10-25 | 2026-10-26..2026-10-30 | {'score_threshold': 66.0, 'min_rr': 1.2, 'ev_gate_model': False} | 71 | -0.071 | 49 | 0.268 | 1.564 | 147 | -0.030 | False | 0.239/0.236 | 0.586 |
| 2026-10-21..2026-10-30 | 2026-10-31..2026-11-04 | {'score_threshold': 66.0, 'min_rr': 1.2, 'ev_gate_model': False} | 88 | 0.226 | 43 | -0.418 | 0.299 | 108 | -0.303 | False | 0.224/0.225 | 0.614 |
| 2026-10-26..2026-11-04 | 2026-11-05..2026-11-09 | {'score_threshold': 66.0, 'min_rr': 1.2, 'ev_gate_model': False} | 84 | 0.007 | 32 | -0.499 | 0.232 | 83 | -0.359 | False | 0.234/0.232 | 0.589 |
| 2026-10-31..2026-11-09 | 2026-11-10..2026-11-14 | {'score_threshold': 54.0, 'min_rr': 0.9, 'ev_gate_model': True} | 23 | 0.291 | 12 | -0.511 | 0.131 | 6 | 0.029 | True | 0.236/0.234 | 0.592 |
| 2026-11-05..2026-11-14 | 2026-11-15..2026-11-19 | {'score_threshold': 70.0, 'min_rr': 0.65, 'ev_gate_model': False} | 52 | 0.139 | 14 | -0.518 | 0.218 | 103 | -0.236 | False | 0.232/0.231 | 0.605 |
| 2026-11-10..2026-11-19 | 2026-11-20..2026-11-24 | {'score_threshold': 70.0, 'min_rr': 0.65, 'ev_gate_model': False} | 42 | 0.092 | 18 | 0.122 | 1.231 | 129 | -0.160 | False | 0.230/0.232 | 0.607 |

## Full period with the configured defaults (in-sample for any tuned parameter)

| key | signals | filled | fill_rate | win_rate | loss_rate | profit_factor | expectancy_r | net_r | net_pnl_pct | max_drawdown_r | max_consecutive_losses | tp1_hit_rate | tp2_hit_rate | tp3_hit_rate | stop_hit_rate | avg_mae_r | avg_mfe_r | avg_minutes_to_tp1 | avg_minutes_to_sl |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| full period | 2081 | 1359 | 0.653 | 0.373 | 0.627 | 0.749 | -0.129 | -174.652 | -174.652 | 180.024 | 18 | 0.351 | 0.201 | 0.039 | 0.581 | 0.902 | 1.298 | 50.182 | 33.125 |


### Strategy performance (full period)

| key | signals | filled | win_rate | profit_factor | expectancy_r | net_r | max_drawdown_r | tp1_hit_rate |
|---|---|---|---|---|---|---|---|---|
| breakout_retest | 260 | 188 | 0.330 | 0.617 | -0.212 | -39.911 | 40.778 | 0.324 |
| compression_breakout | 77 | 57 | 0.333 | 0.617 | -0.233 | -13.273 | 14.743 | 0.333 |
| demand_supply_reaction | 733 | 454 | 0.385 | 0.734 | -0.135 | -61.100 | 65.998 | 0.361 |
| flag_continuation | 59 | 33 | 0.424 | 1.085 | 0.041 | 1.343 | 4.963 | 0.364 |
| fvg_continuation | 631 | 406 | 0.360 | 0.830 | -0.084 | -34.149 | 46.790 | 0.337 |
| liquidity_sweep_reclaim | 21 | 12 | 0.417 | 0.756 | -0.105 | -1.261 | 1.750 | 0.417 |
| pattern_breakout | 3 | 2 | 0.500 | 0.941 | -0.030 | -0.059 | 1.000 | 0.500 |
| range_reversal | 46 | 35 | 0.457 | 0.749 | -0.104 | -3.655 | 6.031 | 0.429 |
| structure_shift_retrace | 27 | 18 | 0.667 | 1.579 | 0.144 | 2.594 | 2.890 | 0.667 |
| trend_pullback | 221 | 151 | 0.371 | 0.706 | -0.161 | -24.335 | 25.626 | 0.331 |
| vwap_reclaim | 3 | 3 | 0.333 | 0.578 | -0.281 | -0.844 | 2.000 | 0.333 |


### Regime performance (full period)

| key | signals | filled | win_rate | profit_factor | expectancy_r | net_r | max_drawdown_r | tp1_hit_rate |
|---|---|---|---|---|---|---|---|---|
| ACCUMULATION | 15 | 9 | 0.556 | 0.955 | -0.020 | -0.179 | 2.000 | 0.556 |
| DISTRIBUTION | 22 | 15 | 0.533 | 0.941 | -0.020 | -0.300 | 4.861 | 0.533 |
| SIDEWAYS | 284 | 191 | 0.429 | 0.729 | -0.127 | -24.226 | 26.800 | 0.419 |
| STRONG_BEARISH_TREND | 627 | 398 | 0.379 | 0.898 | -0.052 | -20.731 | 37.399 | 0.359 |
| STRONG_BULLISH_TREND | 255 | 164 | 0.335 | 0.544 | -0.239 | -39.236 | 41.167 | 0.299 |
| TRANSITIONAL | 254 | 177 | 0.379 | 0.785 | -0.113 | -20.086 | 24.365 | 0.350 |
| WEAK_BEARISH_TREND | 446 | 290 | 0.369 | 0.768 | -0.122 | -35.516 | 52.640 | 0.345 |
| WEAK_BULLISH_TREND | 178 | 115 | 0.278 | 0.434 | -0.299 | -34.379 | 35.003 | 0.261 |


### Long / Short performance (full period)

| key | signals | filled | win_rate | profit_factor | expectancy_r | net_r | max_drawdown_r | tp1_hit_rate |
|---|---|---|---|---|---|---|---|---|
| LONG | 578 | 380 | 0.353 | 0.572 | -0.217 | -82.398 | 86.959 | 0.324 |
| SHORT | 1503 | 979 | 0.381 | 0.816 | -0.094 | -92.254 | 120.274 | 0.362 |


### Symbol performance (full period)

| key | signals | filled | win_rate | profit_factor | expectancy_r | net_r | max_drawdown_r | tp1_hit_rate |
|---|---|---|---|---|---|---|---|---|
| 1000PEPEUSDT | 49 | 39 | 0.359 | 0.559 | -0.228 | -8.908 | 10.622 | 0.333 |
| AKEUSDT | 17 | 12 | 0.333 | 0.515 | -0.267 | -3.204 | 5.013 | 0.333 |
| ARBUSDT | 22 | 13 | 0.154 | 0.316 | -0.465 | -6.051 | 6.396 | 0.154 |
| BNBUSDT | 38 | 17 | 0.235 | 0.357 | -0.341 | -5.800 | 7.620 | 0.235 |
| BTCUSDT | 93 | 55 | 0.418 | 0.864 | -0.062 | -3.425 | 8.818 | 0.418 |
| BZUSDT | 40 | 21 | 0.333 | 0.580 | -0.205 | -4.307 | 4.307 | 0.190 |
| CLUSDT | 62 | 45 | 0.267 | 0.528 | -0.201 | -9.031 | 11.394 | 0.222 |
| DOGEUSDT | 56 | 36 | 0.222 | 0.310 | -0.455 | -16.374 | 16.374 | 0.194 |
| ENAUSDT | 67 | 42 | 0.500 | 1.334 | 0.147 | 6.192 | 7.592 | 0.476 |
| ETHUSDT | 97 | 65 | 0.369 | 0.726 | -0.138 | -9.000 | 12.483 | 0.369 |
| HYPEUSDT | 119 | 83 | 0.398 | 0.801 | -0.102 | -8.442 | 13.846 | 0.398 |
| KORUUSDT | 107 | 69 | 0.333 | 0.545 | -0.272 | -18.797 | 22.925 | 0.319 |
| LSKUSDT | 4 | 1 | 0.000 | 0.000 | -1.000 | -1.000 | 1.000 | 0.000 |
| MUUSDT | 90 | 54 | 0.444 | 0.910 | -0.041 | -2.240 | 7.499 | 0.370 |
| NEARUSDT | 96 | 66 | 0.303 | 0.469 | -0.312 | -20.618 | 22.875 | 0.303 |
| QNTUSDT | 28 | 22 | 0.409 | 0.923 | -0.041 | -0.907 | 7.332 | 0.364 |
| SKHYNIXUSDT | 84 | 63 | 0.476 | 1.149 | 0.062 | 3.924 | 7.870 | 0.444 |
| SKHYUSDT | 59 | 38 | 0.500 | 0.911 | -0.043 | -1.651 | 6.053 | 0.474 |
| SNDKUSDT | 117 | 79 | 0.329 | 0.514 | -0.266 | -21.047 | 21.047 | 0.291 |
| SNXXUSDT | 78 | 50 | 0.480 | 1.530 | 0.203 | 10.174 | 6.088 | 0.460 |
| SOLUSDT | 87 | 54 | 0.352 | 0.603 | -0.225 | -12.158 | 14.866 | 0.333 |
| SOXLUSDT | 106 | 70 | 0.457 | 1.320 | 0.140 | 9.814 | 7.715 | 0.429 |
| SPCXUSDT | 80 | 55 | 0.436 | 1.145 | 0.060 | 3.274 | 4.500 | 0.418 |
| SUIUSDT | 41 | 21 | 0.143 | 0.254 | -0.592 | -12.425 | 14.376 | 0.143 |
| UNIUSDT | 60 | 39 | 0.282 | 0.819 | -0.088 | -3.425 | 8.038 | 0.282 |
| WLDUSDT | 63 | 43 | 0.395 | 0.596 | -0.215 | -9.254 | 10.957 | 0.395 |
| XAGUSDT | 56 | 36 | 0.444 | 1.003 | 0.001 | 0.047 | 3.500 | 0.361 |
| XAUUSDT | 46 | 28 | 0.286 | 0.397 | -0.298 | -8.349 | 9.159 | 0.286 |
| XRPUSDT | 80 | 52 | 0.346 | 0.690 | -0.168 | -8.735 | 12.382 | 0.327 |
| ZECUSDT | 139 | 91 | 0.352 | 0.750 | -0.142 | -12.928 | 17.750 | 0.341 |


### OOS by strategy

| key | signals | filled | win_rate | profit_factor | expectancy_r | net_r | max_drawdown_r | tp1_hit_rate |
|---|---|---|---|---|---|---|---|---|
| breakout_retest | 69 | 49 | 0.327 | 0.827 | -0.098 | -4.794 | 9.304 | 0.306 |
| compression_breakout | 2 | 1 | 1.000 | inf | 0.138 | 0.138 | 0.000 | 1.000 |
| demand_supply_reaction | 135 | 77 | 0.338 | 0.800 | -0.115 | -8.823 | 17.262 | 0.299 |
| flag_continuation | 1 | 0 | - | - | - | - | - | - |
| fvg_continuation | 199 | 122 | 0.295 | 0.591 | -0.225 | -27.430 | 36.255 | 0.221 |
| liquidity_sweep_reclaim | 5 | 3 | 0.000 | 0.000 | -0.833 | -2.500 | 2.500 | 0.000 |
| orderflow_absorption | 1 | 1 | 0.000 | 0.000 | -1.000 | -1.000 | 1.000 | 0.000 |
| range_reversal | 4 | 3 | 0.667 | 0.569 | -0.144 | -0.431 | 1.000 | 0.333 |
| structure_shift_retrace | 8 | 6 | 0.167 | 0.396 | -0.257 | -1.541 | 2.549 | 0.167 |
| trend_pullback | 7 | 3 | 0.667 | 2.599 | 0.533 | 1.599 | 1.000 | 0.667 |


## Raw candidate diagnostics (every recorded candidate, no threshold)

| score bucket | n filled | mean R | TP1 rate |
|---|---|---|---|
| 0-30 | 2377 | -0.237 | 0.396 |
| 30-40 | 5886 | -0.213 | 0.403 |
| 40-50 | 10812 | -0.180 | 0.410 |
| 50-60 | 10507 | -0.186 | 0.390 |
| 60-70 | 4340 | -0.188 | 0.352 |
| 70-101 | 571 | -0.068 | 0.333 |

## Calibration model

```json
{
 "version": "20261127-000920",
 "activated": true,
 "train": {
  "n": 26603,
  "brier_model": 0.22803613697033664,
  "brier_prior": 0.23090685191135674,
  "auc_model": 0.6210810013758871,
  "auc_prior": 0.6079607503331401,
  "mean_pred": 0.39138443032740666,
  "base_rate": 0.39138443032740666
 },
 "holdout": {
  "n": 7832,
  "brier_model": 0.22970998046640018,
  "brier_prior": 0.23164430733609687,
  "auc_model": 0.6159421054771422,
  "auc_prior": 0.6135158954350189,
  "mean_pred": 0.4002157015109411,
  "base_rate": 0.3969611848825332
 },
 "split": "2026-11-14",
 "passed": true,
 "holdout_policy_with_model": {
  "signals": 18,
  "filled": 12,
  "win_rate": 0.5833333333333334,
  "profit_factor": 1.2522102118310818,
  "expectancy_r": 0.10317798103253285,
  "net_r": 1.2381357723903943,
  "max_drawdown_r": 1.9977173720002985
 },
 "holdout_policy_without_model": {
  "signals": 419,
  "filled": 285,
  "win_rate": 0.3473684210526316,
  "profit_factor": 0.7430676316345934,
  "expectancy_r": -0.12954879001046093,
  "net_r": -36.921405152981364,
  "max_drawdown_r": 53.49472372711996
 }
}
```
