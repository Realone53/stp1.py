# Additional diagnostics (2026-08-01 .. 2026-11-25, 30 symbols)

## Calibration of the predicted EV, out-of-sample

Expanding window, weekly retraining (model trained only on trades closed before each test week),
every published and filled candidate in the test weeks (2026-08-29 .. 2026-11-25). Candidates of
the same setup are correlated, so the confidence intervals are optimistic.

| predicted EV bucket | n | mean predicted EV | realized R | 95% CI | predicted P(TP1) | realized TP1 |
|---|---|---|---|---|---|---|
| < -0.40 | 4012 | -0.453 | -0.383 | [-0.411, -0.354] | 0.272 | 0.268 |
| -0.40 .. -0.30 | 10830 | -0.343 | -0.277 | [-0.295, -0.260] | 0.339 | 0.343 |
| -0.30 .. -0.20 | 18441 | -0.249 | -0.181 | [-0.196, -0.167] | 0.389 | 0.404 |
| -0.20 .. -0.15 | 8021 | -0.176 | -0.143 | [-0.164, -0.122] | 0.431 | 0.437 |
| -0.15 .. -0.10 | 4852 | -0.128 | -0.136 | [-0.163, -0.109] | 0.461 | 0.449 |
| -0.10 .. -0.05 | 2059 | -0.080 | -0.107 | [-0.149, -0.063] | 0.484 | 0.471 |
| -0.05 .. 0 | 534 | -0.031 | +0.040 | [-0.047, +0.122] | 0.505 | 0.537 |
| >= 0 | 134 | +0.028 | -0.297 | [-0.449, -0.141] | 0.538 | 0.403 |

The model ranks candidates monotonically in the bulk, but no bucket is reliably positive and the
top bucket (predicted EV >= 0) is over-confident (predicted TP1 54%, realized 40%).

## Round-trip cost as a fraction of the risk

All published, filled candidates (n = 64,427); cost = fees + entry slippage in R.

| cost / risk | Aug-Sep mean R | Oct-Nov mean R |
|---|---|---|
| 0-5% | -0.089 (6313) | -0.054 (7645) |
| 5-8% | -0.181 (8051) | -0.156 (7697) |
| 8-10% | -0.208 (4849) | -0.155 (4324) |
| 10-15% | -0.249 (8336) | -0.257 (6645) |
| > 15% | -0.380 (6096) | -0.406 (4471) |

Mean net R -0.205, mean cost 0.096R, so the gross (pre-fee) expectancy is about -0.11R:
the entries have no edge even before fees; tight stops are hit by 5m noise disproportionately.

Portfolio policy (score >= 60, all portfolio rules), filled trades, mean R [95% CI]:

| max cost / risk | Aug-Sep | Oct-Nov | full |
|---|---|---|---|
| off | -0.204 [-0.250, -0.158] (1392) | -0.132 [-0.186, -0.078] (1280) | -0.169 [-0.204, -0.134] (2672) |
| 12% | -0.186 (1053) | -0.104 (1074) | -0.145 [-0.186, -0.103] (2127) |
| 10% | -0.174 (918) | -0.086 (980) | -0.129 [-0.172, -0.086] (1898) |
| **8% (new default)** | -0.137 (748) | -0.102 (787) | **-0.119 [-0.165, -0.069] (1535)** |
| 6% | -0.088 (481) | -0.101 (559) | -0.095 [-0.155, -0.032] (1040) |
