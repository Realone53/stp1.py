# Independent strategy study (5m, Binance USDT-M archive)

> Measured on historical data with fees, slippage, funding, trade-through limit fills and conservative intra-bar ordering. Every strategy is tested **alone** (own signal slot, own portfolio replay). Past results do not guarantee future results.

- **period**: 2026-08-01 .. 2026-11-25
- **symbols (pool)**: 1000PEPEUSDT, ADAUSDT, AKEUSDT, BANKUSDT, BNBUSDT, BTCUSDT, BZUSDT, CLUSDT, DEXEUSDT, DOGEUSDT, DRAMUSDT, ETHUSDT, EVAAUSDT, EWYUSDT, HYPEUSDT, KORUUSDT, LABUSDT, MUUSDT, SKHYNIXUSDT, SKHYUSDT, SNDKUSDT, SNXXUSDT, SOLUSDT, SOXLUSDT, SPCXUSDT, WLDUSDT, XAGUSDT, XAUUSDT, XRPUSDT, ZECUSDT
- **universe**: each day the top 20 of the pool by the previous day's statistics (survivorship-aware)
- **candidates recorded**: 113527
- **phase-1 seconds**: 0.0
- **order-flow data**: kline taker-buy volume (real, bar level); no L2 / tick history in the archive

## All published candidates (score ≥ research floor)

| group | signals | /day | filled | win | avg R | 95% CI (day-clustered) | PF | net R | max DD R | TP1 | TP2 | TP3 | stop first | hold min |
|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| harmonic_bat | 5 | 0.0 | 5 | 60% | +0.310 | – | 1.78 | +1.551 | +2.000 | 60% | 60% | 0% | 40% | 41 |
| harmonic_butterfly_crab | 3 | 0.0 | 3 | 33% | -0.032 | – | 0.95 | -0.096 | +2.000 | 33% | 33% | 0% | 67% | 40 |
| flag_continuation | 1021 | 8.8 | 624 | 47% | -0.047 | [-0.134, +0.044] | 0.90 | -29.407 | +40.770 | 46% | 23% | 9% | 48% | 64 |
| structure_shift_retrace | 2147 | 18.5 | 1424 | 47% | -0.064 | [-0.113, -0.013] | 0.84 | -91.227 | +110 | 44% | 28% | 3% | 41% | 74 |
| harmonic_gartley | 7 | 0.1 | 7 | 57% | -0.081 | – | 0.81 | -0.567 | +2.000 | 57% | 14% | 0% | 43% | 30 |
| compression_breakout | 1695 | 14.6 | 1126 | 47% | -0.089 | [-0.144, -0.031] | 0.81 | -100 | +108 | 45% | 25% | 10% | 47% | 66 |
| breakout_retest | 1852 | 16.0 | 1256 | 45% | -0.093 | [-0.140, -0.048] | 0.81 | -117 | +133 | 45% | 23% | 10% | 52% | 46 |
| trend_pullback | 3508 | 30.2 | 2329 | 45% | -0.095 | [-0.133, -0.056] | 0.78 | -221 | +225 | 41% | 21% | 9% | 42% | 75 |
| vwap_reclaim | 1258 | 10.8 | 869 | 46% | -0.098 | [-0.169, -0.029] | 0.79 | -85.303 | +96.187 | 45% | 26% | 2% | 52% | 46 |
| pattern_breakout | 2798 | 24.1 | 1843 | 45% | -0.116 | [-0.153, -0.078] | 0.75 | -213 | +218 | 43% | 27% | 11% | 49% | 65 |
| range_reversal | 1519 | 13.1 | 1030 | 48% | -0.120 | [-0.171, -0.072] | 0.74 | -124 | +129 | 47% | 28% | 25% | 49% | 43 |
| liquidity_sweep_reclaim | 3287 | 28.3 | 2176 | 45% | -0.120 | [-0.156, -0.085] | 0.75 | -262 | +264 | 44% | 25% | 4% | 51% | 38 |
| demand_supply_reaction | 5545 | 47.8 | 3364 | 44% | -0.122 | [-0.154, -0.092] | 0.74 | -412 | +416 | 43% | 23% | 7% | 53% | 48 |
| fvg_continuation | 3543 | 30.5 | 2304 | 42% | -0.125 | [-0.166, -0.087] | 0.75 | -289 | +306 | 41% | 24% | 12% | 56% | 47 |
| harmonic_abcd | 51 | 0.4 | 41 | 39% | -0.131 | [-0.354, +0.084] | 0.74 | -5.383 | +8.200 | 39% | 24% | 50% | 56% | 39 |
| hikkake | 1756 | 15.1 | 1185 | 45% | -0.133 | [-0.189, -0.075] | 0.72 | -158 | +158 | 44% | 23% | 8% | 51% | 62 |
| orderflow_absorption | 310 | 2.7 | 269 | 43% | -0.164 | [-0.252, -0.074] | 0.67 | -44.120 | +45.117 | 43% | 22% | 7% | 56% | 41 |
| *ALL (combined) | 8876 | 76.5 | 5733 | 45% | -0.106 | [-0.131, -0.083] | 0.77 | -609 | +609 | 44% | 25% | 10% | 49% | 53 |

## Tradable threshold (grade B and above, regime-adjusted)

| group | signals | /day | filled | win | avg R | 95% CI (day-clustered) | PF | net R | max DD R | TP1 | TP2 | TP3 | stop first | hold min |
|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| orderflow_absorption | 1 | 0.0 | 1 | 100% | +1.365 | – | inf | +1.365 | +0.000 | 100% | 0% | 0% | 0% | 22 |
| harmonic_gartley | 2 | 0.0 | 2 | 100% | +0.814 | – | inf | +1.628 | +0.000 | 100% | 50% | 0% | 0% | 26 |
| hikkake | 67 | 0.6 | 41 | 49% | +0.099 | [-0.190, +0.392] | 1.26 | +4.067 | +4.847 | 49% | 11% | 0% | 44% | 64 |
| harmonic_abcd | 2 | 0.0 | 2 | 50% | +0.048 | – | 1.10 | +0.096 | +1.000 | 50% | 50% | 0% | 50% | 24 |
| flag_continuation | 96 | 0.8 | 64 | 42% | -0.080 | [-0.334, +0.154] | 0.85 | -5.115 | +7.033 | 41% | 27% | 0% | 53% | 55 |
| structure_shift_retrace | 91 | 0.8 | 52 | 42% | -0.102 | [-0.375, +0.164] | 0.78 | -5.325 | +13.039 | 42% | 36% | 0% | 44% | 58 |
| demand_supply_reaction | 949 | 8.2 | 577 | 40% | -0.107 | [-0.187, -0.025] | 0.78 | -61.524 | +71.549 | 38% | 19% | 7% | 56% | 51 |
| fvg_continuation | 997 | 8.6 | 628 | 39% | -0.148 | [-0.227, -0.064] | 0.72 | -93.184 | +98.155 | 37% | 19% | 3% | 57% | 52 |
| breakout_retest | 495 | 4.3 | 352 | 39% | -0.158 | [-0.255, -0.058] | 0.71 | -55.628 | +63.163 | 38% | 16% | 11% | 58% | 46 |
| trend_pullback | 390 | 3.4 | 246 | 36% | -0.163 | [-0.268, -0.045] | 0.66 | -40.090 | +40.090 | 30% | 20% | 0% | 53% | 75 |
| compression_breakout | 46 | 0.4 | 33 | 30% | -0.179 | [-0.503, +0.136] | 0.63 | -5.897 | +8.731 | 30% | 33% | 0% | 67% | 58 |
| range_reversal | 55 | 0.5 | 35 | 40% | -0.266 | [-0.531, +0.007] | 0.50 | -9.326 | +10.769 | 37% | 19% | 0% | 54% | 57 |
| liquidity_sweep_reclaim | 26 | 0.2 | 13 | 38% | -0.279 | [-0.726, +0.219] | 0.52 | -3.631 | +5.134 | 38% | 20% | 0% | 62% | 29 |
| vwap_reclaim | 5 | 0.0 | 4 | 25% | -0.362 | – | 0.52 | -1.448 | +2.000 | 25% | 0% | 0% | 75% | 18 |
| pattern_breakout | 6 | 0.1 | 3 | 0% | -1.000 | – | 0.00 | -3.000 | +3.000 | 0% | 0% | 0% | 100% | 72 |
| harmonic_bat | 0 | 0.0 | 0 | – | – | – | – | – | – | – | – | – | – | – |
| harmonic_butterfly_crab | 0 | 0.0 | 0 | – | – | – | – | – | – | – | – | – | – | – |
| *ALL (combined) | 2488 | 21.4 | 1610 | 41% | -0.114 | [-0.160, -0.070] | 0.77 | -183 | +190 | 38% | 20% | 6% | 54% | 55 |

## Pre-registered verdict (reports/strategy_study/preregistration.md)

| strategy | filled | avg R | 95% CI | proven | failed criteria |
|---|---:|---:|---|---|---|
| harmonic_bat | 5 | +0.310 | – | no | only 5 filled trades (< 100); no CI |
| harmonic_butterfly_crab | 3 | -0.032 | – | no | only 3 filled trades (< 100); mean -0.032R <= 0; no CI; first half -1.000R |
| flag_continuation | 624 | -0.047 | [-0.134, +0.044] | no | mean -0.047R <= 0; CI lower bound <= -0.05R; first half -0.027R; second half -0.070R; tradable-threshold subset -0.080R |
| structure_shift_retrace | 1424 | -0.064 | [-0.113, -0.013] | no | mean -0.064R <= 0; CI lower bound <= -0.05R; first half -0.097R; second half -0.034R; tradable-threshold subset -0.102R |
| harmonic_gartley | 7 | -0.081 | – | no | only 7 filled trades (< 100); mean -0.081R <= 0; no CI; second half -0.281R |
| compression_breakout | 1126 | -0.089 | [-0.144, -0.031] | no | mean -0.089R <= 0; CI lower bound <= -0.05R; first half -0.112R; second half -0.068R; tradable-threshold subset -0.179R |
| breakout_retest | 1256 | -0.093 | [-0.140, -0.048] | no | mean -0.093R <= 0; CI lower bound <= -0.05R; first half -0.111R; second half -0.078R; tradable-threshold subset -0.158R |
| trend_pullback | 2329 | -0.095 | [-0.133, -0.056] | no | mean -0.095R <= 0; CI lower bound <= -0.05R; first half -0.114R; second half -0.076R; tradable-threshold subset -0.163R |
| vwap_reclaim | 869 | -0.098 | [-0.169, -0.029] | no | mean -0.098R <= 0; CI lower bound <= -0.05R; first half -0.147R; second half -0.054R |
| pattern_breakout | 1843 | -0.116 | [-0.153, -0.078] | no | mean -0.116R <= 0; CI lower bound <= -0.05R; first half -0.126R; second half -0.108R |
| range_reversal | 1030 | -0.120 | [-0.171, -0.072] | no | mean -0.120R <= 0; CI lower bound <= -0.05R; first half -0.122R; second half -0.119R; tradable-threshold subset -0.266R |
| liquidity_sweep_reclaim | 2176 | -0.120 | [-0.156, -0.085] | no | mean -0.120R <= 0; CI lower bound <= -0.05R; first half -0.142R; second half -0.102R |
| demand_supply_reaction | 3364 | -0.122 | [-0.154, -0.092] | no | mean -0.122R <= 0; CI lower bound <= -0.05R; first half -0.138R; second half -0.111R; tradable-threshold subset -0.107R |
| fvg_continuation | 2304 | -0.125 | [-0.166, -0.087] | no | mean -0.125R <= 0; CI lower bound <= -0.05R; first half -0.174R; second half -0.085R; tradable-threshold subset -0.148R |
| harmonic_abcd | 41 | -0.131 | [-0.354, +0.084] | no | only 41 filled trades (< 100); mean -0.131R <= 0; CI lower bound <= -0.05R; second half -0.194R |
| hikkake | 1185 | -0.133 | [-0.189, -0.075] | no | mean -0.133R <= 0; CI lower bound <= -0.05R; first half -0.179R; second half -0.093R |
| orderflow_absorption | 269 | -0.164 | [-0.252, -0.074] | no | mean -0.164R <= 0; CI lower bound <= -0.05R; first half -0.144R; second half -0.181R |

**No strategy meets the pre-registered criteria.** No 5m strategy is labelled proven, so there is nothing proven to combine; 5m signals stay marked as unproven / observation.

## The three core strategies and the pattern strategies (all candidates)

### 1. Liquidity sweep + reclaim (+ MSS) — `liquidity_sweep_reclaim`

| group | signals | /day | filled | win | avg R | 95% CI (day-clustered) | PF | net R | max DD R | TP1 | TP2 | TP3 | stop first | hold min |
|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| all | 3287 | 28.3 | 2176 | 45% | -0.120 | [-0.156, -0.085] | 0.75 | -262 | +264 | 44% | 25% | 4% | 51% | 38 |
| first half | 1499 | 25.8 | 984 | 44% | -0.142 | [-0.193, -0.090] | 0.71 | -140 | +146 | 43% | 24% | 3% | 52% | 37 |
| second half | 1788 | 30.8 | 1192 | 45% | -0.102 | [-0.150, -0.053] | 0.78 | -122 | +124 | 45% | 25% | 4% | 50% | 38 |
| LONG | 1685 | 14.5 | 1115 | 44% | -0.133 | [-0.184, -0.078] | 0.72 | -149 | +152 | 44% | 24% | 5% | 52% | 38 |
| SHORT | 1602 | 13.8 | 1061 | 45% | -0.106 | [-0.164, -0.050] | 0.77 | -113 | +115 | 44% | 25% | 2% | 51% | 38 |
| regime ACCUMULATION | 15 | 0.1 | 10 | 60% | +0.198 | [-0.408, +0.767] | 1.52 | +1.979 | +1.850 | 60% | 50% | 0% | 30% | 21 |
| regime DISTRIBUTION | 16 | 0.1 | 7 | 43% | +0.020 | – | 1.05 | +0.139 | +1.738 | 43% | 33% | 0% | 43% | 58 |
| regime SIDEWAYS | 889 | 7.7 | 600 | 46% | -0.073 | [-0.140, -0.009] | 0.84 | -43.646 | +48.086 | 46% | 28% | 0% | 48% | 34 |
| regime STRONG_BEARISH_TREND | 22 | 0.2 | 18 | 39% | -0.255 | [-0.588, +0.093] | 0.52 | -4.588 | +5.054 | 39% | 20% | 0% | 50% | 37 |
| regime STRONG_BULLISH_TREND | 28 | 0.2 | 15 | 47% | -0.161 | [-0.539, +0.256] | 0.61 | -2.415 | +4.501 | 40% | 10% | 0% | 40% | 70 |
| regime TRANSITIONAL | 1524 | 13.1 | 996 | 44% | -0.159 | [-0.218, -0.103] | 0.67 | -158 | +162 | 43% | 22% | 0% | 54% | 39 |
| regime WEAK_BEARISH_TREND | 422 | 3.6 | 278 | 44% | -0.123 | [-0.227, -0.017] | 0.75 | -34.104 | +36.859 | 43% | 23% | 3% | 52% | 38 |
| regime WEAK_BULLISH_TREND | 371 | 3.2 | 252 | 45% | -0.081 | [-0.188, +0.030] | 0.83 | -20.508 | +23.786 | 45% | 27% | 6% | 51% | 39 |
| volatility HIGH_VOLATILITY | 343 | 3.0 | 238 | 45% | -0.134 | [-0.248, -0.019] | 0.72 | -32.005 | +38.088 | 44% | 26% | 9% | 50% | 47 |
| volatility LOW_VOLATILITY | 148 | 1.3 | 103 | 40% | -0.216 | [-0.404, -0.041] | 0.59 | -22.273 | +22.273 | 40% | 21% | 0% | 56% | 36 |
| volatility NORMAL_VOLATILITY | 1298 | 11.2 | 835 | 43% | -0.133 | [-0.193, -0.076] | 0.73 | -111 | +111 | 42% | 24% | 0% | 54% | 38 |
| volatility VOLATILITY_COMPRESSION | 787 | 6.8 | 536 | 45% | -0.138 | [-0.215, -0.069] | 0.72 | -74.136 | +79.973 | 44% | 23% | 4% | 51% | 34 |
| volatility VOLATILITY_EXPANSION | 711 | 6.1 | 464 | 50% | -0.048 | [-0.148, +0.048] | 0.89 | -22.481 | +27.128 | 48% | 27% | 0% | 47% | 37 |
| label: FAILED BREAKDOWN + RECLAIM | 239 | 2.1 | 146 | 42% | -0.215 | [-0.375, -0.063] | 0.59 | -31.390 | +35.437 | 41% | 22% | 0% | 56% | 40 |
| label: FAILED BREAKDOWN + RECLAIM + MSS | 2 | 0.0 | 2 | 100% | +0.380 | – | inf | +0.761 | +0.000 | 100% | 50% | 0% | 0% | 92 |
| label: FAILED BREAKOUT + REJECTION | 210 | 1.8 | 135 | 50% | -0.007 | [-0.174, +0.150] | 0.98 | -0.940 | +12.916 | 49% | 32% | 0% | 47% | 26 |
| label: FAILED BREAKOUT + REJECTION + CHOCH | 2 | 0.0 | 1 | 100% | +0.551 | – | inf | +0.551 | +0.000 | 100% | 0% | 0% | 0% | 39 |
| label: LIQUIDITY SWEEP + RECLAIM | 1430 | 12.3 | 959 | 45% | -0.124 | [-0.184, -0.065] | 0.74 | -119 | +122 | 44% | 25% | 5% | 51% | 38 |
| label: LIQUIDITY SWEEP + RECLAIM + CHOCH | 7 | 0.1 | 3 | 33% | -0.070 | – | 0.77 | -0.209 | +0.891 | 33% | 0% | 0% | 33% | 30 |
| label: LIQUIDITY SWEEP + RECLAIM + MSS | 7 | 0.1 | 5 | 60% | +0.241 | – | 1.60 | +1.205 | +2.000 | 60% | 40% | 0% | 40% | 23 |
| label: LIQUIDITY SWEEP + REJECTION | 1377 | 11.9 | 917 | 44% | -0.121 | [-0.179, -0.059] | 0.75 | -111 | +111 | 44% | 24% | 2% | 51% | 39 |
| label: LIQUIDITY SWEEP + REJECTION + CHOCH | 9 | 0.1 | 5 | 40% | -0.119 | – | 0.80 | -0.595 | +2.000 | 20% | 25% | 0% | 60% | 78 |
| label: LIQUIDITY SWEEP + REJECTION + MSS | 4 | 0.0 | 3 | 33% | -0.244 | – | 0.42 | -0.731 | +1.261 | 33% | 0% | 0% | 67% | 24 |

Costs per filled trade: entry +0.053R, round trip to TP1 +0.234R, funding -0.000R.

### 2. Breakout + retest (+ order flow) — `breakout_retest`

| group | signals | /day | filled | win | avg R | 95% CI (day-clustered) | PF | net R | max DD R | TP1 | TP2 | TP3 | stop first | hold min |
|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| all | 1852 | 16.0 | 1256 | 45% | -0.093 | [-0.140, -0.048] | 0.81 | -117 | +133 | 45% | 23% | 10% | 52% | 46 |
| first half | 842 | 14.5 | 584 | 44% | -0.111 | [-0.182, -0.040] | 0.77 | -65.048 | +80.885 | 43% | 24% | 10% | 54% | 48 |
| second half | 1010 | 17.4 | 672 | 47% | -0.078 | [-0.141, -0.015] | 0.84 | -52.248 | +58.692 | 46% | 23% | 10% | 51% | 45 |
| LONG | 829 | 7.1 | 561 | 44% | -0.112 | [-0.186, -0.042] | 0.77 | -62.985 | +78.361 | 43% | 22% | 9% | 53% | 43 |
| SHORT | 1023 | 8.8 | 695 | 46% | -0.078 | [-0.140, -0.013] | 0.84 | -54.311 | +68.592 | 46% | 25% | 11% | 52% | 48 |
| regime ACCUMULATION | 5 | 0.0 | 3 | 67% | +0.540 | – | 2.62 | +1.621 | +1.000 | 67% | 67% | 0% | 33% | 63 |
| regime DISTRIBUTION | 5 | 0.0 | 5 | 40% | -0.273 | – | 0.42 | -1.365 | +1.365 | 40% | 20% | 0% | 60% | 40 |
| regime SIDEWAYS | 119 | 1.0 | 80 | 44% | -0.108 | [-0.285, +0.076] | 0.77 | -8.615 | +13.012 | 44% | 23% | 3% | 54% | 40 |
| regime STRONG_BEARISH_TREND | 229 | 2.0 | 167 | 44% | -0.073 | [-0.234, +0.105] | 0.86 | -12.140 | +17.688 | 43% | 21% | 10% | 53% | 48 |
| regime STRONG_BULLISH_TREND | 163 | 1.4 | 110 | 42% | -0.076 | [-0.270, +0.128] | 0.85 | -8.389 | +10.778 | 40% | 16% | 8% | 55% | 46 |
| regime TRANSITIONAL | 900 | 7.8 | 595 | 46% | -0.112 | [-0.185, -0.043] | 0.77 | -66.683 | +71.474 | 46% | 25% | 12% | 52% | 48 |
| regime WEAK_BEARISH_TREND | 238 | 2.1 | 161 | 47% | +0.010 | [-0.153, +0.174] | 1.02 | +1.678 | +14.016 | 47% | 27% | 7% | 52% | 46 |
| regime WEAK_BULLISH_TREND | 193 | 1.7 | 135 | 42% | -0.173 | [-0.325, -0.032] | 0.65 | -23.403 | +27.939 | 42% | 16% | 9% | 54% | 39 |
| volatility HIGH_VOLATILITY | 277 | 2.4 | 179 | 46% | -0.065 | [-0.189, +0.058] | 0.86 | -11.705 | +24.378 | 45% | 20% | 7% | 51% | 59 |
| volatility LOW_VOLATILITY | 93 | 0.8 | 65 | 60% | +0.036 | [-0.154, +0.236] | 1.10 | +2.342 | +6.518 | 60% | 26% | 12% | 40% | 37 |
| volatility NORMAL_VOLATILITY | 729 | 6.3 | 497 | 45% | -0.086 | [-0.167, -0.005] | 0.82 | -42.857 | +58.209 | 45% | 24% | 8% | 52% | 44 |
| volatility VOLATILITY_COMPRESSION | 158 | 1.4 | 101 | 45% | -0.127 | [-0.322, +0.059] | 0.75 | -12.798 | +15.549 | 44% | 23% | 10% | 55% | 37 |
| volatility VOLATILITY_EXPANSION | 595 | 5.1 | 414 | 43% | -0.126 | [-0.235, -0.021] | 0.75 | -52.278 | +59.103 | 42% | 23% | 14% | 54% | 46 |
| label: BREAKDOWN RETEST | 174 | 1.5 | 113 | 49% | +0.004 | [-0.166, +0.162] | 1.01 | +0.459 | +9.866 | 49% | 32% | 20% | 50% | 55 |
| label: BREAKDOWN RETEST + ORDER FLOW | 849 | 7.3 | 582 | 46% | -0.094 | [-0.158, -0.029] | 0.81 | -54.770 | +64.910 | 45% | 23% | 9% | 52% | 47 |
| label: BREAKOUT RETEST | 207 | 1.8 | 145 | 46% | -0.054 | [-0.224, +0.118] | 0.88 | -7.886 | +16.069 | 46% | 25% | 12% | 49% | 46 |
| label: BREAKOUT RETEST + ORDER FLOW | 622 | 5.4 | 416 | 44% | -0.132 | [-0.222, -0.050] | 0.74 | -55.099 | +69.228 | 43% | 20% | 9% | 54% | 43 |

Costs per filled trade: entry +0.052R, round trip to TP1 +0.257R, funding -0.000R.

### 3a. Harmonic Bat / Alt Bat + PRZ — `harmonic_bat`

| group | signals | /day | filled | win | avg R | 95% CI (day-clustered) | PF | net R | max DD R | TP1 | TP2 | TP3 | stop first | hold min |
|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| all | 5 | 0.0 | 5 | 60% | +0.310 | – | 1.78 | +1.551 | +2.000 | 60% | 60% | 0% | 40% | 41 |
| first half | 1 | 0.0 | 1 | 100% | +1.198 | – | inf | +1.198 | +0.000 | 100% | 100% | 0% | 0% | 38 |
| second half | 4 | 0.1 | 4 | 50% | +0.088 | – | 1.18 | +0.353 | +2.000 | 50% | 50% | 0% | 50% | 42 |
| LONG | 3 | 0.0 | 3 | 33% | -0.295 | – | 0.56 | -0.885 | +2.000 | 33% | 33% | 0% | 67% | 26 |
| SHORT | 2 | 0.0 | 2 | 100% | +1.218 | – | inf | +2.436 | +0.000 | 100% | 100% | 0% | 0% | 63 |
| regime SIDEWAYS | 2 | 0.0 | 2 | 100% | +1.156 | – | inf | +2.312 | +0.000 | 100% | 100% | 0% | 0% | 32 |
| regime TRANSITIONAL | 2 | 0.0 | 2 | 50% | +0.119 | – | 1.24 | +0.239 | +1.000 | 50% | 50% | 0% | 50% | 53 |
| regime WEAK_BEARISH_TREND | 1 | 0.0 | 1 | 0% | -1.000 | – | 0.00 | -1.000 | +1.000 | 0% | 0% | 0% | 100% | 36 |
| volatility HIGH_VOLATILITY | 1 | 0.0 | 1 | 100% | +1.115 | – | inf | +1.115 | +0.000 | 100% | 100% | 0% | 0% | 25 |
| volatility NORMAL_VOLATILITY | 2 | 0.0 | 2 | 50% | +0.099 | – | 1.20 | +0.198 | +1.000 | 50% | 50% | 0% | 50% | 28 |
| volatility VOLATILITY_COMPRESSION | 1 | 0.0 | 1 | 0% | -1.000 | – | 0.00 | -1.000 | +1.000 | 0% | 0% | 0% | 100% | 36 |
| volatility VOLATILITY_EXPANSION | 1 | 0.0 | 1 | 100% | +1.238 | – | inf | +1.238 | +0.000 | 100% | 100% | 0% | 0% | 88 |
| label: HARMONIC BAT 15m PRZ | 1 | 0.0 | 1 | 0% | -1.000 | – | 0.00 | -1.000 | +1.000 | 0% | 0% | 0% | 100% | 18 |
| label: HARMONIC BAT 5m PRZ | 4 | 0.0 | 4 | 75% | +0.638 | – | 3.55 | +2.551 | +1.000 | 75% | 75% | 0% | 25% | 47 |

Costs per filled trade: entry +0.052R, round trip to TP1 +0.212R, funding +0.000R.

### 3b. Harmonic AB=CD + PRZ — `harmonic_abcd`

| group | signals | /day | filled | win | avg R | 95% CI (day-clustered) | PF | net R | max DD R | TP1 | TP2 | TP3 | stop first | hold min |
|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| all | 51 | 0.4 | 41 | 39% | -0.131 | [-0.354, +0.084] | 0.74 | -5.383 | +8.200 | 39% | 24% | 50% | 56% | 39 |
| first half | 12 | 0.2 | 9 | 56% | +0.093 | – | 1.24 | +0.834 | +3.466 | 56% | 25% | 0% | 44% | 52 |
| second half | 39 | 0.7 | 32 | 34% | -0.194 | [-0.423, +0.037] | 0.64 | -6.217 | +7.657 | 34% | 23% | 50% | 59% | 36 |
| LONG | 28 | 0.2 | 24 | 46% | -0.060 | [-0.358, +0.243] | 0.86 | -1.439 | +3.744 | 46% | 19% | 0% | 50% | 45 |
| SHORT | 23 | 0.2 | 17 | 29% | -0.232 | [-0.610, +0.177] | 0.60 | -3.944 | +5.960 | 29% | 29% | 50% | 65% | 31 |
| regime SIDEWAYS | 15 | 0.1 | 12 | 67% | +0.420 | [-0.061, +0.945] | 2.76 | +5.043 | +2.425 | 67% | 50% | 0% | 25% | 30 |
| regime TRANSITIONAL | 21 | 0.2 | 16 | 44% | -0.113 | [-0.576, +0.339] | 0.77 | -1.813 | +4.088 | 44% | 14% | 0% | 56% | 50 |
| regime WEAK_BEARISH_TREND | 10 | 0.1 | 8 | 12% | -0.514 | – | 0.22 | -4.112 | +4.318 | 12% | 14% | 50% | 75% | 31 |
| regime WEAK_BULLISH_TREND | 5 | 0.0 | 5 | 0% | -0.900 | – | 0.00 | -4.500 | +4.500 | 0% | 0% | 0% | 100% | 38 |
| volatility HIGH_VOLATILITY | 4 | 0.0 | 3 | 0% | -0.768 | – | 0.00 | -2.305 | +2.305 | 0% | 0% | 0% | 100% | 87 |
| volatility LOW_VOLATILITY | 2 | 0.0 | 2 | 0% | -0.750 | – | 0.00 | -1.500 | +1.500 | 0% | 0% | 0% | 100% | 7 |
| volatility NORMAL_VOLATILITY | 27 | 0.2 | 20 | 50% | +0.092 | [-0.260, +0.440] | 1.23 | +1.839 | +3.047 | 50% | 28% | 0% | 45% | 42 |
| volatility VOLATILITY_COMPRESSION | 12 | 0.1 | 11 | 55% | +0.141 | [-0.261, +0.663] | 1.41 | +1.551 | +2.398 | 55% | 36% | 100% | 36% | 26 |
| volatility VOLATILITY_EXPANSION | 6 | 0.1 | 5 | 0% | -0.994 | – | 0.00 | -4.968 | +4.968 | 0% | 0% | 0% | 100% | 43 |
| label: HARMONIC ABCD 15m PRZ | 14 | 0.1 | 9 | 33% | -0.211 | – | 0.60 | -1.902 | +3.807 | 33% | 25% | 0% | 67% | 31 |
| label: HARMONIC ABCD 5m PRZ | 37 | 0.3 | 32 | 41% | -0.109 | [-0.392, +0.159] | 0.78 | -3.481 | +5.604 | 41% | 23% | 50% | 53% | 41 |

Costs per filled trade: entry +0.056R, round trip to TP1 +0.251R, funding +0.001R.

### 3c. Harmonic Gartley + PRZ — `harmonic_gartley`

| group | signals | /day | filled | win | avg R | 95% CI (day-clustered) | PF | net R | max DD R | TP1 | TP2 | TP3 | stop first | hold min |
|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| all | 7 | 0.1 | 7 | 57% | -0.081 | – | 0.81 | -0.567 | +2.000 | 57% | 14% | 0% | 43% | 30 |
| first half | 3 | 0.1 | 3 | 67% | +0.186 | – | 1.56 | +0.557 | +1.000 | 67% | 33% | 0% | 33% | 33 |
| second half | 4 | 0.1 | 4 | 50% | -0.281 | – | 0.44 | -1.123 | +2.000 | 50% | 0% | 0% | 50% | 27 |
| LONG | 5 | 0.0 | 5 | 80% | +0.287 | – | 2.43 | +1.434 | +1.000 | 80% | 20% | 0% | 20% | 39 |
| SHORT | 2 | 0.0 | 2 | 0% | -1.000 | – | 0.00 | -2.000 | +2.000 | 0% | 0% | 0% | 100% | 6 |
| regime SIDEWAYS | 2 | 0.0 | 2 | 50% | -0.270 | – | 0.46 | -0.540 | +1.000 | 50% | 0% | 0% | 50% | 38 |
| regime TRANSITIONAL | 4 | 0.0 | 4 | 75% | +0.243 | – | 1.97 | +0.973 | +1.000 | 75% | 25% | 0% | 25% | 28 |
| regime WEAK_BEARISH_TREND | 1 | 0.0 | 1 | 0% | -1.000 | – | 0.00 | -1.000 | +1.000 | 0% | 0% | 0% | 100% | 20 |
| volatility LOW_VOLATILITY | 1 | 0.0 | 1 | 0% | -1.000 | – | 0.00 | -1.000 | +1.000 | 0% | 0% | 0% | 100% | 2 |
| volatility NORMAL_VOLATILITY | 4 | 0.0 | 4 | 75% | +0.243 | – | 1.97 | +0.973 | +1.000 | 75% | 25% | 0% | 25% | 30 |
| volatility VOLATILITY_COMPRESSION | 1 | 0.0 | 1 | 100% | +0.460 | – | inf | +0.460 | +0.000 | 100% | 0% | 0% | 0% | 66 |
| volatility VOLATILITY_EXPANSION | 1 | 0.0 | 1 | 0% | -1.000 | – | 0.00 | -1.000 | +1.000 | 0% | 0% | 0% | 100% | 20 |
| label: HARMONIC GARTLEY 15m PRZ | 1 | 0.0 | 1 | 0% | -1.000 | – | 0.00 | -1.000 | +1.000 | 0% | 0% | 0% | 100% | 2 |
| label: HARMONIC GARTLEY 5m PRZ | 6 | 0.1 | 6 | 67% | +0.072 | – | 1.22 | +0.434 | +2.000 | 67% | 17% | 0% | 33% | 34 |

Costs per filled trade: entry +0.049R, round trip to TP1 +0.197R, funding +0.000R.

### 3d. Harmonic Butterfly / Crab / Deep Crab — `harmonic_butterfly_crab`

| group | signals | /day | filled | win | avg R | 95% CI (day-clustered) | PF | net R | max DD R | TP1 | TP2 | TP3 | stop first | hold min |
|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| all | 3 | 0.0 | 3 | 33% | -0.032 | – | 0.95 | -0.096 | +2.000 | 33% | 33% | 0% | 67% | 40 |
| first half | 1 | 0.0 | 1 | 0% | -1.000 | – | 0.00 | -1.000 | +1.000 | 0% | 0% | 0% | 100% | 25 |
| second half | 2 | 0.0 | 2 | 50% | +0.452 | – | 1.90 | +0.904 | +1.000 | 50% | 50% | 0% | 50% | 48 |
| LONG | 2 | 0.0 | 2 | 50% | +0.452 | – | 1.90 | +0.904 | +1.000 | 50% | 50% | 0% | 50% | 48 |
| SHORT | 1 | 0.0 | 1 | 0% | -1.000 | – | 0.00 | -1.000 | +1.000 | 0% | 0% | 0% | 100% | 25 |
| regime SIDEWAYS | 1 | 0.0 | 1 | 0% | -1.000 | – | 0.00 | -1.000 | +1.000 | 0% | 0% | 0% | 100% | 25 |
| regime WEAK_BEARISH_TREND | 2 | 0.0 | 2 | 50% | +0.452 | – | 1.90 | +0.904 | +1.000 | 50% | 50% | 0% | 50% | 48 |
| volatility NORMAL_VOLATILITY | 2 | 0.0 | 2 | 50% | +0.452 | – | 1.90 | +0.904 | +1.000 | 50% | 50% | 0% | 50% | 39 |
| volatility VOLATILITY_COMPRESSION | 1 | 0.0 | 1 | 0% | -1.000 | – | 0.00 | -1.000 | +1.000 | 0% | 0% | 0% | 100% | 43 |
| label: HARMONIC BUTTERFLY 5m PRZ | 1 | 0.0 | 1 | 0% | -1.000 | – | 0.00 | -1.000 | +1.000 | 0% | 0% | 0% | 100% | 43 |
| label: HARMONIC DEEP CRAB 15m PRZ | 1 | 0.0 | 1 | 0% | -1.000 | – | 0.00 | -1.000 | +1.000 | 0% | 0% | 0% | 100% | 25 |
| label: HARMONIC DEEP CRAB 5m PRZ | 1 | 0.0 | 1 | 100% | +1.904 | – | inf | +1.904 | +0.000 | 100% | 100% | 0% | 0% | 53 |

Costs per filled trade: entry +0.051R, round trip to TP1 +0.273R, funding +0.000R.

### Flag continuation — `flag_continuation`

| group | signals | /day | filled | win | avg R | 95% CI (day-clustered) | PF | net R | max DD R | TP1 | TP2 | TP3 | stop first | hold min |
|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| all | 1021 | 8.8 | 624 | 47% | -0.047 | [-0.134, +0.044] | 0.90 | -29.407 | +40.770 | 46% | 23% | 9% | 48% | 64 |
| first half | 483 | 8.3 | 304 | 48% | -0.027 | [-0.156, +0.101] | 0.94 | -8.148 | +26.203 | 46% | 24% | 8% | 46% | 67 |
| second half | 538 | 9.3 | 320 | 46% | -0.070 | [-0.189, +0.055] | 0.85 | -22.344 | +39.339 | 45% | 23% | 10% | 50% | 62 |
| LONG | 445 | 3.8 | 271 | 48% | -0.048 | [-0.173, +0.087] | 0.89 | -13.113 | +21.759 | 46% | 25% | 9% | 46% | 64 |
| SHORT | 576 | 5.0 | 353 | 47% | -0.046 | [-0.156, +0.066] | 0.90 | -16.294 | +20.790 | 46% | 22% | 9% | 50% | 65 |
| regime SIDEWAYS | 84 | 0.7 | 51 | 49% | -0.033 | [-0.290, +0.206] | 0.93 | -1.697 | +8.075 | 49% | 28% | 11% | 47% | 58 |
| regime STRONG_BEARISH_TREND | 258 | 2.2 | 155 | 45% | -0.041 | [-0.223, +0.131] | 0.91 | -6.321 | +13.502 | 42% | 29% | 12% | 50% | 72 |
| regime STRONG_BULLISH_TREND | 207 | 1.8 | 133 | 50% | -0.005 | [-0.187, +0.186] | 0.99 | -0.623 | +12.590 | 47% | 19% | 6% | 46% | 67 |
| regime TRANSITIONAL | 293 | 2.5 | 178 | 48% | -0.096 | [-0.242, +0.054] | 0.79 | -17.000 | +22.095 | 48% | 19% | 7% | 47% | 55 |
| regime WEAK_BEARISH_TREND | 108 | 0.9 | 68 | 46% | +0.007 | [-0.240, +0.241] | 1.02 | +0.457 | +9.143 | 46% | 25% | 14% | 54% | 74 |
| regime WEAK_BULLISH_TREND | 71 | 0.6 | 39 | 46% | -0.108 | [-0.369, +0.170] | 0.75 | -4.223 | +8.110 | 46% | 26% | 7% | 44% | 61 |
| volatility HIGH_VOLATILITY | 250 | 2.2 | 143 | 49% | +0.030 | [-0.130, +0.196] | 1.07 | +4.305 | +12.227 | 45% | 32% | 11% | 43% | 82 |
| volatility LOW_VOLATILITY | 48 | 0.4 | 34 | 59% | +0.139 | [-0.149, +0.465] | 1.35 | +4.722 | +3.083 | 59% | 19% | 0% | 41% | 54 |
| volatility NORMAL_VOLATILITY | 418 | 3.6 | 255 | 47% | -0.084 | [-0.216, +0.055] | 0.82 | -21.470 | +30.243 | 46% | 23% | 14% | 49% | 59 |
| volatility VOLATILITY_COMPRESSION | 78 | 0.7 | 46 | 46% | -0.059 | [-0.324, +0.214] | 0.87 | -2.699 | +5.040 | 43% | 24% | 8% | 48% | 67 |
| volatility VOLATILITY_EXPANSION | 227 | 2.0 | 146 | 45% | -0.098 | [-0.262, +0.080] | 0.80 | -14.266 | +17.833 | 44% | 17% | 5% | 52% | 58 |
| label: BEAR FLAG CONTINUATION | 576 | 5.0 | 353 | 47% | -0.046 | [-0.156, +0.066] | 0.90 | -16.294 | +20.790 | 46% | 22% | 9% | 50% | 65 |
| label: BULL FLAG CONTINUATION | 445 | 3.8 | 271 | 48% | -0.048 | [-0.173, +0.087] | 0.89 | -13.113 | +21.759 | 46% | 25% | 9% | 46% | 64 |

Costs per filled trade: entry +0.052R, round trip to TP1 +0.233R, funding -0.000R.

### Hikkake — `hikkake`

| group | signals | /day | filled | win | avg R | 95% CI (day-clustered) | PF | net R | max DD R | TP1 | TP2 | TP3 | stop first | hold min |
|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| all | 1756 | 15.1 | 1185 | 45% | -0.133 | [-0.189, -0.075] | 0.72 | -158 | +158 | 44% | 23% | 8% | 51% | 62 |
| first half | 789 | 13.6 | 555 | 44% | -0.179 | [-0.251, -0.109] | 0.64 | -99.111 | +101 | 42% | 23% | 0% | 52% | 64 |
| second half | 967 | 16.7 | 630 | 47% | -0.093 | [-0.177, -0.011] | 0.80 | -58.501 | +58.501 | 45% | 23% | 16% | 50% | 61 |
| LONG | 858 | 7.4 | 576 | 43% | -0.189 | [-0.270, -0.105] | 0.63 | -109 | +112 | 41% | 23% | 12% | 54% | 61 |
| SHORT | 898 | 7.7 | 609 | 48% | -0.080 | [-0.170, +0.015] | 0.82 | -48.702 | +69.276 | 46% | 24% | 5% | 49% | 64 |
| regime ACCUMULATION | 13 | 0.1 | 9 | 67% | +0.238 | – | 2.24 | +2.142 | +1.340 | 67% | 43% | 0% | 33% | 67 |
| regime DISTRIBUTION | 13 | 0.1 | 10 | 30% | -0.502 | [-0.877, -0.055] | 0.26 | -5.025 | +5.025 | 30% | 22% | 0% | 60% | 37 |
| regime SIDEWAYS | 452 | 3.9 | 312 | 43% | -0.171 | [-0.271, -0.069] | 0.66 | -53.318 | +53.318 | 42% | 24% | 0% | 52% | 58 |
| regime STRONG_BEARISH_TREND | 148 | 1.3 | 99 | 47% | +0.005 | [-0.196, +0.203] | 1.01 | +0.488 | +9.173 | 45% | 35% | 25% | 47% | 62 |
| regime STRONG_BULLISH_TREND | 126 | 1.1 | 82 | 34% | -0.302 | [-0.504, -0.098] | 0.49 | -24.741 | +26.767 | 33% | 13% | 0% | 60% | 56 |
| regime TRANSITIONAL | 565 | 4.9 | 374 | 49% | -0.099 | [-0.197, -0.001] | 0.78 | -36.839 | +49.431 | 46% | 26% | 0% | 49% | 68 |
| regime WEAK_BEARISH_TREND | 239 | 2.1 | 160 | 50% | -0.048 | [-0.206, +0.107] | 0.89 | -7.740 | +22.732 | 47% | 19% | 0% | 48% | 70 |
| regime WEAK_BULLISH_TREND | 200 | 1.7 | 139 | 41% | -0.234 | [-0.374, -0.087] | 0.54 | -32.579 | +33.005 | 41% | 17% | 15% | 57% | 52 |
| volatility HIGH_VOLATILITY | 219 | 1.9 | 149 | 51% | +0.052 | [-0.118, +0.229] | 1.13 | +7.801 | +12.305 | 48% | 32% | 0% | 42% | 84 |
| volatility LOW_VOLATILITY | 95 | 0.8 | 72 | 51% | -0.025 | [-0.253, +0.221] | 0.94 | -1.800 | +7.554 | 49% | 25% | 0% | 47% | 53 |
| volatility NORMAL_VOLATILITY | 743 | 6.4 | 499 | 42% | -0.191 | [-0.269, -0.111] | 0.62 | -95.517 | +95.517 | 40% | 22% | 11% | 54% | 58 |
| volatility VOLATILITY_COMPRESSION | 325 | 2.8 | 221 | 46% | -0.192 | [-0.294, -0.081] | 0.63 | -42.475 | +43.591 | 45% | 22% | 0% | 53% | 57 |
| volatility VOLATILITY_EXPANSION | 374 | 3.2 | 244 | 47% | -0.105 | [-0.229, +0.013] | 0.77 | -25.620 | +32.218 | 45% | 24% | 11% | 50% | 66 |
| label: HIKKAKE (FAILED INSIDE-BAR BREAKDOWN) | 858 | 7.4 | 576 | 43% | -0.189 | [-0.270, -0.105] | 0.63 | -109 | +112 | 41% | 23% | 12% | 54% | 61 |
| label: HIKKAKE (FAILED INSIDE-BAR BREAKOUT) | 898 | 7.7 | 609 | 48% | -0.080 | [-0.170, +0.015] | 0.82 | -48.702 | +69.276 | 46% | 24% | 5% | 49% | 64 |

Costs per filled trade: entry +0.049R, round trip to TP1 +0.199R, funding -0.000R.

