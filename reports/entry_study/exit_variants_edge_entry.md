# Exit-policy study

Period 1785542400000 .. 1795651199999 (ms). Same published signals; only exit management differs.

| variant | trades | win % | avg R | net R | PF | max DD R | TP1 % | full stop % | avg R H1 | avg R H2 | paired ΔR/trade [95% CI] | avg R (EV gate) | paired ΔR EV gate |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| base | 1751 | 39.6 | -0.138 | -241.8 | 0.72 | 242.8 | 37.7 | 54.6 | -0.151 | -0.127 | — | +0.193 (5) | — |
| tp_pull_0.15ATR | 1757 | 41.1 | -0.151 | -265.0 | 0.70 | 265.4 | 39.3 | 53.2 | -0.152 | -0.150 | -0.000 [-0.011, +0.011] | +0.048 (5) | -0.146 [-0.321, -0.023] |
| tp_pull_0.30ATR | 1778 | 44.0 | -0.130 | -230.7 | 0.73 | 231.1 | 42.4 | 51.3 | -0.135 | -0.127 | +0.011 [-0.005, +0.028] | -0.139 (5) | -0.332 [-0.638, -0.046] |

EV threshold sweep on the model holdout (23.4 days): filled trades/day and avg R

| variant | EV ≥ off | EV ≥ -0.2 | EV ≥ -0.1 | EV ≥ -0.05 | EV ≥ 0 |
|---|---|---|---|---|---|
| base | 17.1/d, -0.202R | 14.9/d, -0.246R | 6.2/d, -0.126R | 1.5/d, -0.005R | 0.2/d, +0.193R |
| tp_pull_0.15ATR | 17.1/d, -0.238R | 14.6/d, -0.267R | 6.0/d, -0.165R | 1.4/d, -0.131R | 0.2/d, +0.048R |
| tp_pull_0.30ATR | 17.9/d, -0.210R | 16.6/d, -0.207R | 5.4/d, -0.119R | 1.2/d, -0.149R | 0.2/d, -0.139R |
