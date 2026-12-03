# 1h / 4h signal study → 4h swing mode

**Question:** the 5m engine has no measurable edge after costs (see `reports/wf_v2`, `reports/trend_study`,
`reports/entry_study`). Do higher timeframes give entries and targets that hold up?

**Answer, in short:** one rule held up on data it was not tuned on. It sells the end of a relief rally
inside a 4h downtrend. It was positive in 2025 and 2026 and flat in 2024. Every long rule, every 1h rule and
every mean-reversion or sweep rule lost money after costs. The live swing mode (`qse/swing`) runs exactly
this rule; `tests/test_swing.py` checks that the live code and the research code fire on the same bars with
the same stops.

## Method (no lookahead)

| | |
|---|---|
| Data | Binance USDT-M archive (data.binance.vision), 1h klines; 4h bars are resampled from complete 1h bars |
| Universe | Each month: the top 60 USDT perpetuals by the **previous** month's quote volume, so delisted coins stay in (no survivorship bias) |
| Periods | 2025-01..2025-12 development · 2026-01..2026-11 holdout · 2024-01..2024-12 extra out-of-sample year |
| Signal | Evaluated on a bar's close; entry at the next bar's open (market) |
| Exits | Simulated on 1h bars. A bar that touches both the stop and a target counts as the stop. A target needs a 0.02% trade-through to fill |
| Costs | Entry 0.08% (taker + slippage) · targets 0.02% (maker) · stop/time exits 0.08% · funding approx. 0.01%/8h (longs pay, shorts receive) |
| One position per symbol | A symbol is busy until its trade closes |
| Statistics | Mean R per trade. 95% CIs are a day-clustered bootstrap (trades on the same day move together). H1/H2 are the two halves of the period |
| Control | Same symbols, same number of trades and the same exits, but random bars. Direction comes from the trend filter, stop 1.5 ATR |

Scripts: `tools/swing/monthly_volume.py` (universe input), `tools/swing/fetch_1h.py` (klines),
`tools/swing/research.py` (all rules, simulation, controls). Raw results: `reports/swing_study/results/*.json`.

## 1. Development year 2025: 24 rules

The rule families were:
- **breakout:** close beyond the 20/55-bar range, in the trend.
- **pullback:** a dip in the trend; the trigger is an EMA20 touch or an RSI turn.
- **mean reversion:** a Bollinger re-entry when ADX < 20.
- **sweep:** a reclaim of the previous day's high or low.

Each family was run on 1h and 4h with three exit styles: a trailing stop, TP1 + TP2, or a fixed TP.

No 1h rule was reliably positive. The best was breakout55_1h_trail at +0.08R, CI [−0.04, +0.24], and it
made +0.01R in 2026. Every mean-reversion and sweep rule was negative on both timeframes (for example,
sweep_1h −0.14R and meanrev_1h −0.13R). On 4h:

| rule (4h) | n | win | avg R | 95% CI | random control |
|---|---:|---:|---:|---|---:|
| breakout20 trail | 2234 | 40% | **+0.172** | [+0.015, +0.334] | +0.121 |
| breakout55 trail | 1535 | 41% | +0.137 | [−0.051, +0.345] | +0.164 |
| breakout20 TP1+trail | 2290 | 51% | +0.106 | [−0.016, +0.240] | +0.046 |
| pullback RSI, TP1 1R / TP2 2.5R | 2126 | 54% | +0.072 | [−0.041, +0.182] | +0.012 |
| pullback EMA20 TP1+TP2 | 4121 | 51% | +0.015 | [−0.067, +0.100] | +0.001 |

## 2. Pre-registration, then the 2026 holdout

The pre-registration was written after the 2025 run and before 2026 was run. It is in
`preregistration.txt`.
- **Primary rule:** breakout20_4h_trail.
- **Secondary rules:** breakout20_4h_tp1trail, breakout55_4h_trail and pullback_rsi_4h_tp2.
- **Pass criterion for 2026:** mean > 0, CI lower bound > −0.05, both halves > 0, and better than the random control.

| rule (4h), 2026-01..11 | n | win | avg R | 95% CI | H1 / H2 | control | verdict |
|---|---:|---:|---:|---|---|---:|---|
| breakout20 trail (primary) | 2222 | 34% | −0.043 | [−0.153, +0.077] | −0.03 / −0.05 | +0.032 | **fail** |
| breakout20 TP1+trail | 2288 | 47% | −0.041 | [−0.141, +0.062] | −0.03 / −0.05 | +0.011 | fail |
| breakout55 trail | 1502 | 37% | +0.011 | [−0.115, +0.145] | +0.02 / −0.00 | +0.001 | fail |
| pullback RSI TP1+TP2 | 1763 | 55% | **+0.076** | [−0.011, +0.162] | +0.09 / +0.06 | −0.019 | **pass** |

The breakout edge from 2025 did not repeat; its 2025 random control was almost as good, which
suggests it was the 2025 market rather than the rule. The RSI pullback passed.

## 3. Long vs short split (found after the holdout, so it needs a fresh test)

The pullback rule was broken down after the holdout. Shorts carry all of the edge, and longs lose in every year:

| pullback RSI 4h | 2024 | 2025 | 2026 |
|---|---:|---:|---:|
| both sides | −0.086 (n 1977) | +0.072 (n 2126) | +0.076 (n 1763) |
| **short only** | **−0.010** (n 1082) [−0.14, +0.13] | **+0.173** (n 1501) [+0.03, +0.30] | **+0.191** (n 1107) [+0.06, +0.30] |
| long only | −0.179 (n 895) | −0.172 (n 625) | −0.120 (n 656) |
| short, random bars in a downtrend (control) | −0.064 | −0.001 | +0.002 |
| short at every downtrend bar (no RSI timing) | −0.020 | +0.055 | +0.049 |

Because the short-only split was chosen after seeing 2025 and 2026, **2024 is the only fresh test of it.**
In 2024 it was flat (−0.01R; first half +0.12, second half −0.16 during the Q4 altcoin rally). So the
honest summary is this:
- The rule works while altcoins trend down.
- It does not lose much when they don't, but it does not earn either.
- The RSI timing beat shorting every downtrend bar by +0.12R in 2025 and +0.14R in 2026, and by +0.01R in 2024.
- The random control was about zero in 2025 and 2026, and −0.06R in 2024.

Two filters were tried and **not adopted**: shorting only when ≥ 50% of the universe is in a 4h
downtrend, or only when BTC is in one. They helped in 2025 and 2026, but in 2024 they were worse
(−0.07 / −0.11R).

## 4. Sensitivity (pullback RSI 4h, both sides; 2025 / 2026)

| variant | 2025 | 2026 |
|---|---:|---:|
| base (RSI 40/60, TP1 1R 50%, TP2 2.5R, 240h) | +0.072 | +0.076 |
| RSI 35/65 | +0.136 | +0.031 |
| RSI 45/55 | +0.016 | +0.058 |
| TP2 2.0R / 3.0R | +0.058 / +0.083 | +0.068 / +0.069 |
| TP1 0.8R / 1.2R | +0.067 / +0.075 | +0.055 / +0.081 |
| TP1 then 3-ATR trail | +0.112 | +0.055 |
| max hold 120h | +0.060 | +0.060 |
| **costs ×2** | +0.044 | +0.040 |
| 1h instead of 4h | −0.053 | −0.078 |
| majors only / alts only | +0.028 / +0.076 | +0.131 / +0.069 |

No neighbour of the base parameters is clearly better in both years, so the base values were kept.
The result also survives doubled costs.

## 5. What the live rule does (qse/swing/core.py)

**SHORT** when, on a closed 4h bar:
- EMA50 < EMA200 and the close is below EMA200;
- RSI14 was above 60 on the previous bar and is now at or below 60.

The rest of the plan:
- **Entry:** market, now (the next bar's open).
- **Stop:** the highest high of the last 3 bars + 0.5 ATR14, clipped to 0.8–3.0 ATR (on average 6–8% of the price).
- **TP1:** 1R. Close 50% there, then move the stop to break-even (plus fees).
- **TP2:** 2.5R.
- **Time exit:** after 240h (10 days).

## 6. Outcome profile and portfolio reality (short only)

| | 2024 | 2025 | 2026 |
|---|---:|---:|---:|
| signals per day | 3.0 | 4.1 | 3.3 |
| winners | 50% | 57% | 60% |
| full stop-outs | 49% | 42% | 38% |
| TP2 reached | 17% | 23% | 19% |
| average hold | 67h | 75h | 83h |

The signals cluster: when altcoins start falling, many of them trigger together. A trader cannot
take 40 correlated shorts at once, so the study replayed the signals with a cap on concurrent positions,
taking them first come, first served:

| max open | 2024 avg R / net / max DD | 2025 | 2026 |
|---|---|---|---|
| 5 | +0.012 / +5R / 21R | +0.042 / +17R / 31R | +0.092 / +36R / 18R |
| **10 (default)** | **+0.012 / +7R / 42R** | **+0.067 / +47R / 48R** | **+0.066 / +46R / 33R** |
| 20 | +0.004 / +4R / 79R | +0.104 / +116R / 71R | +0.170 / +166R / 37R |
| no cap | −0.010 / −10R / 104R | +0.173 / +260R / 77R | +0.191 / +212R / 42R |

With the default cap of 10, the expectation is roughly +0.07R per signal in a falling altcoin market
and about zero in a rising one. Drawdowns of 30–50R happened. That is why the default suggested risk is
**0.25% of the account per signal**: 10 open signals put 2.5% at risk, and a 48R drawdown is about 12%.
The cap and the risk were not optimised; choosing them on these tables would be overfitting.

## 7. Limitations

- **Regime-dependent:** it shorts relief rallies in altcoin downtrends. In a broad altcoin bull market
  (like late 2024) it does not earn.
- **Unproven parts:** the short-only choice was made after the holdout, and its only fresh test, 2024,
  was flat.
- **Approximate costs:** funding is approximated, and slippage on small caps in fast markets can be larger.
- **Live universe:** the live engine uses the current 24h volume top 60, not the previous month's ranking.
- **Win rate:** about 55% means 4–6 losses in a row are normal.
- **No percentage of success is guaranteed or implied.**
