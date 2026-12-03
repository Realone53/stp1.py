# Exit-policy study

Period 1785542400000 .. 1795651199999 (ms). Same published signals; only exit management differs.

| variant | trades | win % | avg R | net R | PF | max DD R | TP1 % | full stop % | avg R H1 | avg R H2 | paired ΔR/trade [95% CI] | avg R (EV gate) | paired ΔR EV gate |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| base | 1590 | 40.5 | -0.122 | -194.5 | 0.76 | 199.6 | 38.2 | 54.2 | -0.129 | -0.117 | — | +0.153 (5) | — |
| tp_pull_0.15ATR | 1587 | 41.5 | -0.133 | -211.7 | 0.73 | 214.3 | 39.3 | 53.4 | -0.142 | -0.127 | -0.007 [-0.018, +0.005] | +0.370 (5) | +0.217 [-0.090, +0.788] |
| tp_pull_0.30ATR | 1599 | 43.8 | -0.126 | -202.1 | 0.74 | 203.5 | 42.1 | 51.8 | -0.129 | -0.125 | +0.013 [-0.006, +0.033] | +0.326 (5) | +0.173 [-0.154, +0.725] |

EV threshold sweep on the model holdout (23.4 days): filled trades/day and avg R

| variant | EV ≥ off | EV ≥ -0.2 | EV ≥ -0.1 | EV ≥ -0.05 | EV ≥ 0 |
|---|---|---|---|---|---|
| base | 16.9/d, -0.208R | 15.2/d, -0.192R | 5.9/d, -0.200R | 1.5/d, -0.122R | 0.2/d, +0.153R |
| tp_pull_0.15ATR | 16.4/d, -0.226R | 13.6/d, -0.252R | 5.9/d, -0.231R | 1.4/d, -0.186R | 0.2/d, +0.370R |
| tp_pull_0.30ATR | 17.0/d, -0.237R | 14.7/d, -0.244R | 5.5/d, -0.265R | 1.2/d, -0.165R | 0.2/d, +0.326R |
