# QSE Backtest & Walk-Forward Report

> All numbers are measured on historical Binance USDT-M data (data.binance.vision) with fees, slippage, funding, trade-through limit fills and conservative intra-bar ordering. Past performance does not guarantee future results.

## Setup

- **period**: 2026-08-01 .. 2026-11-25
- **symbols (pool)**: BTCUSDT, ETHUSDT, SNDKUSDT, SKHYNIXUSDT, SOXLUSDT, SOLUSDT, MUUSDT, XAUUSDT, KORUUSDT, SPCXUSDT, XAGUSDT, CLUSDT, SKHYUSDT, ZECUSDT, HYPEUSDT, BANKUSDT, XRPUSDT, LABUSDT, DOGEUSDT, BZUSDT, AKEUSDT, DRAMUSDT, DEXEUSDT, EWYUSDT, BNBUSDT, EVAAUSDT, 1000PEPEUSDT, ADAUSDT, WLDUSDT, SNXXUSDT
- **candidates recorded (score >= floor)**: 164844
- **published**: 98620
- **filled**: 64463
- **fees**: maker 0.020% / taker 0.050%
- **limit fill model**: trade-through >= 1 tick / 0.5 bps
- **intra-bar ordering**: 1m bars; ambiguous bars simulated both ways, worse outcome kept
- **order-flow data**: kline taker-buy volume (REAL_BAR); no tick/L2 history in this backtest
- **phase-1 seconds**: 1774.4
- **default tradable threshold (B)**: 60.0

## Out-of-sample (walk-forward) — the honest estimate

| key | signals | filled | fill_rate | win_rate | loss_rate | profit_factor | expectancy_r | net_r | net_pnl_pct | max_drawdown_r |
|---|---|---|---|---|---|---|---|---|---|---|
| OOS (all folds) | 1002 | 655 | 0.654 | 0.366 | 0.634 | 0.780 | -0.120 | -78.770 | -78.770 | 88.776 |


Bootstrap 95% CI of OOS expectancy: [-0.204, -0.043] R per filled trade (n=655).


### Deployed live policy, out-of-sample

Configured tradable threshold + calibrated EV gate (only in folds whose model passed the leakage-free inner validation), no parameter search:

| key | signals | filled | fill_rate | win_rate | loss_rate | profit_factor | expectancy_r | net_r | net_pnl_pct | max_drawdown_r |
|---|---|---|---|---|---|---|---|---|---|---|
| policy OOS | 3052 | 1978 | 0.648 | 0.381 | 0.619 | 0.704 | -0.155 | -305.840 | -305.840 | 323.675 |


Bootstrap 95% CI: [-0.198, -0.110] R per filled trade (n=1978).


### Folds

| train | test | params | IS n | IS exp R | OOS n | OOS exp R | OOS PF | policy n | policy exp R | model used | model OOS brier (model/prior) | model OOS AUC |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2026-08-01..2026-08-10 | 2026-08-11..2026-08-15 | {'score_threshold': 70.0, 'min_rr': 0.9, 'ev_gate_model': False} | 21 | 0.001 | 14 | -0.556 | 0.077 | 7 | -0.100 | True | 0.236/0.233 | 0.548 |
| 2026-08-06..2026-08-15 | 2026-08-16..2026-08-20 | {'score_threshold': 58.0, 'min_rr': 0.65, 'ev_gate_model': True} | 22 | 0.358 | 16 | 0.222 | 1.496 | 9 | 0.496 | True | 0.229/0.226 | 0.574 |
| 2026-08-11..2026-08-20 | 2026-08-21..2026-08-25 | {'score_threshold': 62.0, 'min_rr': 1.2, 'ev_gate_model': False} | 117 | -0.141 | 78 | 0.079 | 1.157 | 154 | 0.035 | False | 0.247/0.239 | 0.576 |
| 2026-08-16..2026-08-25 | 2026-08-26..2026-08-30 | {'score_threshold': 58.0, 'min_rr': 1.2, 'ev_gate_model': False} | 207 | -0.003 | 67 | -0.220 | 0.537 | 78 | -0.423 | False | 0.235/0.230 | 0.546 |
| 2026-08-21..2026-08-30 | 2026-08-31..2026-09-04 | {'score_threshold': 70.0, 'min_rr': 0.9, 'ev_gate_model': False} | 30 | 0.243 | 17 | -0.099 | 0.822 | 5 | 0.266 | True | 0.226/0.227 | 0.606 |
| 2026-08-26..2026-09-04 | 2026-09-05..2026-09-09 | {'score_threshold': 70.0, 'min_rr': 0.9, 'ev_gate_model': False} | 30 | -0.084 | 23 | -0.109 | 0.814 | 120 | -0.213 | False | 0.242/0.235 | 0.544 |
| 2026-08-31..2026-09-09 | 2026-09-10..2026-09-14 | {'score_threshold': 54.0, 'min_rr': 1.2, 'ev_gate_model': True} | 42 | 0.406 | 15 | 0.346 | 1.648 | 10 | -0.479 | True | 0.243/0.237 | 0.535 |
| 2026-09-05..2026-09-14 | 2026-09-15..2026-09-19 | {'score_threshold': 70.0, 'min_rr': 1.2, 'ev_gate_model': False} | 28 | -0.019 | 6 | -0.714 | 0.000 | 119 | -0.207 | False | 0.227/0.227 | 0.596 |
| 2026-09-10..2026-09-19 | 2026-09-20..2026-09-24 | {'score_threshold': 70.0, 'min_rr': 0.9, 'ev_gate_model': False} | 28 | -0.080 | 34 | -0.186 | 0.700 | 125 | -0.193 | False | 0.234/0.230 | 0.584 |
| 2026-09-15..2026-09-24 | 2026-09-25..2026-09-29 | {'score_threshold': 66.0, 'min_rr': 1.2, 'ev_gate_model': False} | 80 | -0.199 | 38 | -0.195 | 0.683 | 92 | -0.278 | False | 0.235/0.230 | 0.583 |
| 2026-09-20..2026-09-29 | 2026-09-30..2026-10-04 | {'score_threshold': 70.0, 'min_rr': 1.2, 'ev_gate_model': False} | 36 | -0.176 | 10 | 0.198 | 1.402 | 88 | -0.273 | False | 0.235/0.236 | 0.584 |
| 2026-09-25..2026-10-04 | 2026-10-05..2026-10-09 | {'score_threshold': 70.0, 'min_rr': 0.65, 'ev_gate_model': False} | 26 | 0.049 | 36 | -0.166 | 0.685 | 148 | -0.040 | False | 0.240/0.233 | 0.542 |
| 2026-09-30..2026-10-09 | 2026-10-10..2026-10-14 | {'score_threshold': 70.0, 'min_rr': 0.65, 'ev_gate_model': False} | 54 | 0.064 | 11 | -0.304 | 0.498 | 125 | -0.028 | False | 0.241/0.229 | 0.558 |
| 2026-10-05..2026-10-14 | 2026-10-15..2026-10-19 | {'score_threshold': 62.0, 'min_rr': 1.2, 'ev_gate_model': False} | 115 | 0.010 | 49 | -0.272 | 0.566 | 112 | -0.040 | False | 0.245/0.237 | 0.565 |
| 2026-10-10..2026-10-19 | 2026-10-20..2026-10-24 | {'score_threshold': 62.0, 'min_rr': 0.65, 'ev_gate_model': False} | 220 | -0.009 | 123 | -0.189 | 0.650 | 133 | -0.144 | False | 0.239/0.238 | 0.597 |
| 2026-10-15..2026-10-24 | 2026-10-25..2026-10-29 | {'score_threshold': 66.0, 'min_rr': 1.2, 'ev_gate_model': False} | 73 | -0.030 | 34 | 0.092 | 1.186 | 122 | -0.002 | False | 0.247/0.238 | 0.549 |
| 2026-10-20..2026-10-29 | 2026-10-30..2026-11-03 | {'score_threshold': 70.0, 'min_rr': 1.2, 'ev_gate_model': False} | 31 | 0.594 | 9 | -0.070 | 0.885 | 123 | -0.152 | False | 0.228/0.228 | 0.599 |
| 2026-10-25..2026-11-03 | 2026-11-04..2026-11-08 | {'score_threshold': 70.0, 'min_rr': 0.9, 'ev_gate_model': False} | 32 | 0.711 | 26 | -0.220 | 0.656 | 94 | -0.290 | False | 0.237/0.230 | 0.589 |
| 2026-10-30..2026-11-08 | 2026-11-09..2026-11-13 | {'score_threshold': 70.0, 'min_rr': 0.65, 'ev_gate_model': False} | 34 | -0.102 | 26 | 0.125 | 1.264 | 138 | -0.104 | False | 0.241/0.238 | 0.561 |
| 2026-11-04..2026-11-13 | 2026-11-14..2026-11-18 | {'score_threshold': 70.0, 'min_rr': 0.9, 'ev_gate_model': False} | 48 | -0.123 | 8 | -0.544 | 0.000 | 88 | -0.377 | False | 0.233/0.232 | 0.604 |
| 2026-11-09..2026-11-18 | 2026-11-19..2026-11-23 | {'score_threshold': 70.0, 'min_rr': 0.9, 'ev_gate_model': False} | 31 | 0.073 | 15 | -0.045 | 0.916 | 88 | -0.318 | False | 0.245/0.242 | 0.546 |

## Full period with the configured defaults (in-sample for any tuned parameter)

| key | signals | filled | fill_rate | win_rate | loss_rate | profit_factor | expectancy_r | net_r | net_pnl_pct | max_drawdown_r | max_consecutive_losses | tp1_hit_rate | tp2_hit_rate | tp3_hit_rate | stop_hit_rate | avg_mae_r | avg_mfe_r | avg_minutes_to_tp1 | avg_minutes_to_sl |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| full period | 4116 | 2672 | 0.649 | 0.377 | 0.623 | 0.676 | -0.169 | -452.229 | -452.229 | 456.600 | 13 | 0.363 | 0.179 | 0.066 | 0.571 | 0.894 | 1.229 | 46.191 | 29.888 |


### Strategy performance (full period)

| key | signals | filled | win_rate | profit_factor | expectancy_r | net_r | max_drawdown_r | tp1_hit_rate |
|---|---|---|---|---|---|---|---|---|
| breakout_retest | 547 | 390 | 0.382 | 0.718 | -0.148 | -57.771 | 61.365 | 0.377 |
| compression_breakout | 71 | 48 | 0.354 | 0.685 | -0.182 | -8.738 | 10.887 | 0.354 |
| demand_supply_reaction | 1243 | 758 | 0.398 | 0.747 | -0.127 | -96.315 | 96.433 | 0.385 |
| flag_continuation | 53 | 37 | 0.351 | 0.636 | -0.225 | -8.324 | 12.678 | 0.351 |
| fvg_continuation | 1586 | 1034 | 0.357 | 0.621 | -0.200 | -207.257 | 212.553 | 0.343 |
| liquidity_sweep_reclaim | 52 | 41 | 0.293 | 0.466 | -0.350 | -14.330 | 15.414 | 0.293 |
| pattern_breakout | 3 | 2 | 0.500 | 0.429 | -0.226 | -0.452 | 0.791 | 0.500 |
| range_reversal | 76 | 52 | 0.519 | 0.904 | -0.037 | -1.931 | 4.243 | 0.500 |
| structure_shift_retrace | 62 | 35 | 0.429 | 0.566 | -0.202 | -7.073 | 9.939 | 0.429 |
| trend_pullback | 421 | 273 | 0.374 | 0.658 | -0.184 | -50.195 | 52.354 | 0.333 |
| vwap_reclaim | 2 | 2 | 0.500 | 1.156 | 0.078 | 0.156 | 1.000 | 0.500 |


### Regime performance (full period)

| key | signals | filled | win_rate | profit_factor | expectancy_r | net_r | max_drawdown_r | tp1_hit_rate |
|---|---|---|---|---|---|---|---|---|
| ACCUMULATION | 30 | 17 | 0.706 | 1.636 | 0.184 | 3.123 | 2.571 | 0.706 |
| DISTRIBUTION | 41 | 28 | 0.357 | 0.397 | -0.348 | -9.733 | 9.733 | 0.357 |
| SIDEWAYS | 488 | 300 | 0.407 | 0.747 | -0.125 | -37.363 | 48.767 | 0.403 |
| STRONG_BEARISH_TREND | 1079 | 681 | 0.385 | 0.740 | -0.137 | -93.137 | 99.217 | 0.370 |
| STRONG_BULLISH_TREND | 855 | 553 | 0.351 | 0.605 | -0.207 | -114.457 | 119.170 | 0.329 |
| TRANSITIONAL | 448 | 293 | 0.372 | 0.635 | -0.203 | -59.619 | 61.207 | 0.352 |
| WEAK_BEARISH_TREND | 636 | 436 | 0.385 | 0.698 | -0.157 | -68.379 | 69.345 | 0.369 |
| WEAK_BULLISH_TREND | 539 | 364 | 0.360 | 0.613 | -0.200 | -72.664 | 72.978 | 0.354 |


### Long / Short performance (full period)

| key | signals | filled | win_rate | profit_factor | expectancy_r | net_r | max_drawdown_r | tp1_hit_rate |
|---|---|---|---|---|---|---|---|---|
| LONG | 1815 | 1180 | 0.364 | 0.623 | -0.197 | -232.882 | 236.758 | 0.349 |
| SHORT | 2301 | 1492 | 0.388 | 0.718 | -0.147 | -219.347 | 223.403 | 0.374 |


### Symbol performance (full period)

| key | signals | filled | win_rate | profit_factor | expectancy_r | net_r | max_drawdown_r | tp1_hit_rate |
|---|---|---|---|---|---|---|---|---|
| 1000PEPEUSDT | 162 | 114 | 0.351 | 0.663 | -0.179 | -20.390 | 23.688 | 0.325 |
| ADAUSDT | 88 | 49 | 0.204 | 0.195 | -0.592 | -28.991 | 28.991 | 0.204 |
| AKEUSDT | 44 | 29 | 0.379 | 0.875 | -0.059 | -1.720 | 6.997 | 0.379 |
| BANKUSDT | 17 | 11 | 0.364 | 0.597 | -0.180 | -1.985 | 4.578 | 0.364 |
| BNBUSDT | 95 | 60 | 0.383 | 0.621 | -0.195 | -11.709 | 13.630 | 0.367 |
| BTCUSDT | 174 | 112 | 0.420 | 0.855 | -0.071 | -7.959 | 23.277 | 0.402 |
| BZUSDT | 102 | 62 | 0.258 | 0.323 | -0.394 | -24.416 | 24.416 | 0.258 |
| CLUSDT | 140 | 101 | 0.297 | 0.446 | -0.315 | -31.817 | 33.109 | 0.287 |
| DEXEUSDT | 1 | 0 | - | - | - | - | - | - |
| DOGEUSDT | 146 | 97 | 0.340 | 0.541 | -0.244 | -23.682 | 25.151 | 0.320 |
| DRAMUSDT | 113 | 70 | 0.400 | 0.615 | -0.203 | -14.200 | 14.975 | 0.386 |
| ETHUSDT | 187 | 112 | 0.357 | 0.699 | -0.154 | -17.302 | 18.953 | 0.339 |
| EVAAUSDT | 10 | 9 | 0.333 | 0.501 | -0.268 | -2.416 | 2.935 | 0.333 |
| EWYUSDT | 51 | 36 | 0.417 | 0.770 | -0.117 | -4.203 | 7.949 | 0.417 |
| HYPEUSDT | 237 | 163 | 0.380 | 0.628 | -0.187 | -30.435 | 32.845 | 0.380 |
| KORUUSDT | 211 | 129 | 0.388 | 0.666 | -0.183 | -23.562 | 27.801 | 0.380 |
| LABUSDT | 3 | 2 | 0.000 | 0.000 | -1.000 | -2.000 | 2.000 | 0.000 |
| MUUSDT | 170 | 110 | 0.436 | 0.723 | -0.141 | -15.463 | 19.803 | 0.409 |
| SKHYNIXUSDT | 194 | 128 | 0.375 | 0.728 | -0.140 | -17.927 | 21.436 | 0.375 |
| SKHYUSDT | 165 | 114 | 0.491 | 0.955 | -0.020 | -2.249 | 12.267 | 0.465 |
| SNDKUSDT | 225 | 137 | 0.336 | 0.655 | -0.195 | -26.731 | 31.572 | 0.307 |
| SNXXUSDT | 153 | 98 | 0.459 | 0.975 | -0.012 | -1.175 | 11.723 | 0.439 |
| SOLUSDT | 207 | 125 | 0.424 | 0.896 | -0.052 | -6.541 | 13.780 | 0.408 |
| SOXLUSDT | 217 | 129 | 0.442 | 1.017 | 0.008 | 0.989 | 16.090 | 0.426 |
| SPCXUSDT | 150 | 106 | 0.292 | 0.475 | -0.302 | -32.045 | 34.029 | 0.274 |
| WLDUSDT | 134 | 95 | 0.400 | 0.727 | -0.133 | -12.610 | 13.337 | 0.400 |
| XAGUSDT | 146 | 91 | 0.407 | 0.736 | -0.122 | -11.110 | 13.908 | 0.374 |
| XAUUSDT | 91 | 50 | 0.300 | 0.450 | -0.333 | -16.645 | 17.746 | 0.300 |
| XRPUSDT | 204 | 140 | 0.393 | 0.743 | -0.132 | -18.526 | 21.856 | 0.371 |
| ZECUSDT | 279 | 193 | 0.347 | 0.581 | -0.235 | -45.409 | 46.885 | 0.342 |


### OOS by strategy

| key | signals | filled | win_rate | profit_factor | expectancy_r | net_r | max_drawdown_r | tp1_hit_rate |
|---|---|---|---|---|---|---|---|---|
| breakout_retest | 128 | 96 | 0.385 | 0.856 | -0.079 | -7.630 | 19.418 | 0.354 |
| compression_breakout | 15 | 8 | 0.500 | 1.628 | 0.254 | 2.033 | 1.988 | 0.500 |
| demand_supply_reaction | 311 | 184 | 0.380 | 0.798 | -0.110 | -20.291 | 28.370 | 0.359 |
| flag_continuation | 11 | 6 | 0.500 | 2.032 | 0.516 | 3.097 | 1.000 | 0.500 |
| fvg_continuation | 452 | 307 | 0.349 | 0.714 | -0.158 | -48.578 | 55.197 | 0.322 |
| liquidity_sweep_reclaim | 11 | 7 | 0.429 | 0.816 | -0.092 | -0.641 | 2.479 | 0.286 |
| pattern_breakout | 3 | 2 | 0.500 | 1.253 | 0.124 | 0.249 | 0.983 | 0.500 |
| range_reversal | 4 | 3 | 0.333 | 0.614 | -0.193 | -0.579 | 1.500 | 0.333 |
| structure_shift_retrace | 14 | 10 | 0.400 | 0.797 | -0.105 | -1.047 | 2.567 | 0.400 |
| trend_pullback | 53 | 32 | 0.312 | 0.685 | -0.168 | -5.382 | 8.960 | 0.250 |


## Raw candidate diagnostics (every recorded candidate, no threshold)

| score bucket | n filled | mean R | TP1 rate |
|---|---|---|---|
| 0-30 | 4415 | -0.249 | 0.395 |
| 30-40 | 11106 | -0.215 | 0.407 |
| 40-50 | 20246 | -0.220 | 0.393 |
| 50-60 | 19676 | -0.183 | 0.396 |
| 60-70 | 7942 | -0.197 | 0.362 |
| 70-101 | 1042 | -0.115 | 0.345 |

## Calibration model

```json
{
 "version": "20261203-171802",
 "activated": true,
 "train": {
  "n": 50326,
  "brier_model": 0.2304800448297133,
  "brier_prior": 0.2325279878768685,
  "auc_model": 0.6020099441492984,
  "auc_prior": 0.5954181792206152,
  "mean_pred": 0.38898382545801374,
  "base_rate": 0.38898382545801374
 },
 "holdout": {
  "n": 14094,
  "brier_model": 0.23332031905958467,
  "brier_prior": 0.23531077761175437,
  "auc_model": 0.5971823019428656,
  "auc_prior": 0.5920082649828008,
  "mean_pred": 0.40476229498392974,
  "base_rate": 0.4013764722576983
 },
 "split": "2026-11-01",
 "passed": true,
 "holdout_policy_with_model": {
  "signals": 9,
  "filled": 5,
  "win_rate": 0.6,
  "profit_factor": 1.3821154552491135,
  "expectancy_r": 0.15284966574268188,
  "net_r": 0.7642483287134094,
  "max_drawdown_r": 2.000045583644795
 },
 "holdout_policy_without_model": {
  "signals": 754,
  "filled": 503,
  "win_rate": 0.3538767395626243,
  "profit_factor": 0.5901788268232193,
  "expectancy_r": -0.22213137850809483,
  "net_r": -111.7320833895717,
  "max_drawdown_r": 115.78823611800527
 }
}
```
