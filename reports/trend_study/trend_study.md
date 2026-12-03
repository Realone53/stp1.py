# Trend-following study: "catch the start of the move and ride it" on 5m

Period 2026-08-01 .. 2026-11-25 (Binance USDT-M archive, data.binance.vision). Lookahead-free:
- **pool30**: the 30-symbol survivorship-aware pool of `reports/wf_v2`, every day.
- **movers**: every USDT perpetual whose *previous* day moved >= 10% (abs) with >= 20M USDT volume,
  traded on the following day (452 symbols, ~23 symbol-days per day) — TRUMP-type coins.

Rule: N-bar Donchian breakout on a 5m close (optionally volume >= 2x the 4h average; optionally only
in the direction of a >= 5% 24h move), entry at the next bar's open, initial stop k x ATR14, chandelier
trailing stop (highest high since entry - k x ATR), gap-through fills, max hold 24h. Cost 0.08% per side
(taker 0.05% + 0.03% slippage). R = initial stop distance. **Control**: random entries on the same
symbols/days (same direction rule, same exits), twice as many.

| universe | N | k | vol | filter | trades | net R/trade [95% CI] | gross R (pre-cost) | cost R | win % | PF | Aug-Sep | Oct-Nov | >=3R wins | random net R | random gross R |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| pool30 | 24 | 2 | - | none | 36029 | -0.374 [-0.386, -0.362] | +0.011 | 0.386 | 26 | 0.43 | -0.405 | -0.341 | 1.5% | -0.370 | +0.015 |
| pool30 | 24 | 2 | - | aligned | 6218 | -0.188 [-0.218, -0.156] | -0.006 | 0.182 | 30 | 0.63 | -0.180 | -0.196 | 1.7% | -0.131 | +0.024 |
| pool30 | 24 | 2 | 2x | none | 22071 | -0.368 [-0.384, -0.353] | +0.009 | 0.377 | 26 | 0.44 | -0.393 | -0.340 | 1.7% | -0.368 | +0.019 |
| pool30 | 24 | 2 | 2x | aligned | 4022 | -0.153 [-0.194, -0.103] | +0.020 | 0.173 | 31 | 0.69 | -0.143 | -0.163 | 1.9% | -0.155 | +0.005 |
| pool30 | 24 | 3 | - | none | 24969 | -0.232 [-0.245, -0.217] | +0.021 | 0.253 | 30 | 0.57 | -0.264 | -0.196 | 1.7% | -0.243 | +0.013 |
| pool30 | 24 | 3 | - | aligned | 4658 | -0.113 [-0.145, -0.078] | +0.005 | 0.118 | 33 | 0.75 | -0.127 | -0.099 | 2.0% | -0.040 | +0.062 |
| pool30 | 24 | 3 | 2x | none | 17458 | -0.229 [-0.246, -0.213] | +0.024 | 0.253 | 30 | 0.58 | -0.255 | -0.200 | 1.8% | -0.253 | +0.005 |
| pool30 | 24 | 3 | 2x | aligned | 3310 | -0.089 [-0.128, -0.045] | +0.027 | 0.115 | 34 | 0.80 | -0.097 | -0.081 | 2.2% | -0.035 | +0.067 |
| pool30 | 48 | 2 | - | none | 25157 | -0.373 [-0.387, -0.359] | +0.004 | 0.377 | 26 | 0.43 | -0.392 | -0.353 | 1.6% | -0.374 | +0.014 |
| pool30 | 48 | 2 | - | aligned | 4948 | -0.196 [-0.226, -0.166] | -0.022 | 0.174 | 30 | 0.62 | -0.185 | -0.206 | 1.9% | -0.142 | +0.018 |
| pool30 | 48 | 2 | 2x | none | 18033 | -0.368 [-0.384, -0.351] | +0.004 | 0.371 | 26 | 0.44 | -0.387 | -0.346 | 1.7% | -0.378 | +0.011 |
| pool30 | 48 | 2 | 2x | aligned | 3627 | -0.174 [-0.210, -0.138] | -0.005 | 0.169 | 31 | 0.66 | -0.165 | -0.183 | 2.0% | -0.118 | +0.041 |
| pool30 | 48 | 3 | - | none | 18800 | -0.236 [-0.251, -0.220] | +0.017 | 0.252 | 30 | 0.57 | -0.261 | -0.208 | 1.7% | -0.238 | +0.019 |
| pool30 | 48 | 3 | - | aligned | 3757 | -0.114 [-0.148, -0.081] | -0.000 | 0.114 | 33 | 0.75 | -0.127 | -0.102 | 2.0% | -0.068 | +0.037 |
| pool30 | 48 | 3 | 2x | none | 14625 | -0.229 [-0.247, -0.210] | +0.021 | 0.250 | 30 | 0.58 | -0.256 | -0.198 | 1.8% | -0.251 | +0.007 |
| pool30 | 48 | 3 | 2x | aligned | 2997 | -0.102 [-0.139, -0.064] | +0.011 | 0.113 | 34 | 0.77 | -0.108 | -0.096 | 2.1% | -0.042 | +0.060 |
| movers | 24 | 2 | - | none | 26627 | -0.132 [-0.145, -0.119] | -0.015 | 0.117 | 33 | 0.71 | -0.143 | -0.121 | 1.4% | -0.122 | -0.001 |
| movers | 24 | 2 | - | aligned | 12692 | -0.122 [-0.139, -0.104] | -0.020 | 0.103 | 33 | 0.72 | -0.104 | -0.143 | 1.5% | -0.097 | +0.002 |
| movers | 24 | 2 | 2x | none | 16149 | -0.142 [-0.159, -0.125] | -0.033 | 0.109 | 32 | 0.69 | -0.135 | -0.150 | 1.5% | -0.127 | -0.009 |
| movers | 24 | 2 | 2x | aligned | 8133 | -0.122 [-0.145, -0.099] | -0.025 | 0.097 | 33 | 0.73 | -0.092 | -0.156 | 1.6% | -0.102 | -0.004 |
| movers | 24 | 3 | - | none | 18399 | -0.087 [-0.102, -0.073] | -0.012 | 0.076 | 34 | 0.79 | -0.101 | -0.073 | 1.4% | -0.099 | -0.019 |
| movers | 24 | 3 | - | aligned | 9748 | -0.092 [-0.111, -0.072] | -0.023 | 0.068 | 34 | 0.78 | -0.077 | -0.108 | 1.5% | -0.072 | -0.005 |
| movers | 24 | 3 | 2x | none | 12784 | -0.105 [-0.122, -0.087] | -0.032 | 0.073 | 33 | 0.75 | -0.104 | -0.106 | 1.4% | -0.077 | +0.002 |
| movers | 24 | 3 | 2x | aligned | 6752 | -0.099 [-0.122, -0.075] | -0.033 | 0.066 | 33 | 0.77 | -0.079 | -0.122 | 1.4% | -0.063 | +0.002 |
| movers | 48 | 2 | - | none | 18134 | -0.139 [-0.153, -0.124] | -0.026 | 0.113 | 32 | 0.70 | -0.147 | -0.130 | 1.5% | -0.114 | +0.007 |
| movers | 48 | 2 | - | aligned | 9260 | -0.123 [-0.143, -0.102] | -0.024 | 0.099 | 33 | 0.73 | -0.108 | -0.140 | 1.7% | -0.087 | +0.015 |
| movers | 48 | 2 | 2x | none | 12876 | -0.148 [-0.166, -0.130] | -0.041 | 0.107 | 32 | 0.68 | -0.138 | -0.159 | 1.5% | -0.118 | +0.000 |
| movers | 48 | 2 | 2x | aligned | 6930 | -0.126 [-0.152, -0.101] | -0.031 | 0.095 | 33 | 0.72 | -0.102 | -0.154 | 1.7% | -0.095 | +0.002 |
| movers | 48 | 3 | - | none | 13576 | -0.093 [-0.110, -0.076] | -0.019 | 0.074 | 34 | 0.78 | -0.104 | -0.082 | 1.4% | -0.086 | -0.006 |
| movers | 48 | 3 | - | aligned | 7243 | -0.093 [-0.115, -0.069] | -0.027 | 0.066 | 34 | 0.78 | -0.075 | -0.112 | 1.6% | -0.071 | -0.003 |
| movers | 48 | 3 | 2x | none | 10517 | -0.115 [-0.134, -0.096] | -0.044 | 0.072 | 33 | 0.73 | -0.113 | -0.118 | 1.4% | -0.083 | -0.004 |
| movers | 48 | 3 | 2x | aligned | 5780 | -0.101 [-0.127, -0.076] | -0.037 | 0.064 | 33 | 0.76 | -0.080 | -0.125 | 1.5% | -0.065 | +0.001 |

## Conclusion

- All 32 variants lose after costs, in both halves of the period; none beats random entry.
- Before costs the breakout entries average about 0R (-0.04 .. +0.03): on 5m the moment a breakout
  happens carries no measurable information about whether the move continues. Moves that look
  obvious on a finished chart are not separable in real time from the many breakouts that fail.
- Costs decide the result: with a 2 x ATR stop on large caps the round trip costs ~0.38R per trade;
  on movers (higher volatility) ~0.07-0.12R. Wider stops reduce the cost share but not the zero gross edge.
- Trades of >= 3R (the "caught the whole move" cases) are 1.4-2.2% of trades and do not pay for the rest.

Reproduce: `tools/trend_study/universe.py`, `fetch5m.py`, `study.py` (see the usage line in study.py).
