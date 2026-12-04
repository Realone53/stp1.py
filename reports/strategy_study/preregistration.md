# Pre-registration (written before the 4-month independent run finished)

Written: 2026-12-04 20:22 UTC, while `tools/strategy_study.py --start 2026-08-01 --end 2026-11-25` was running
and before any of its results were looked at.

A strategy counts as **proven** (allowed to send tradable 5m signals) only if, tested alone, all of these hold:

1. Filled trades ≥ 100 over the 4 months (all published candidates, score ≥ research floor).
2. Mean net R per filled trade > 0 (fees, slippage, funding included).
3. Day-clustered bootstrap 95% CI lower bound > −0.05R.
4. Both halves of the period (Aug 1 – Oct 3 and Oct 3 – Nov 25) have mean R > 0.
5. The same strategy at the tradable threshold (grade B+) is not negative by more than 0.05R if it has ≥ 30 fills.

Harmonic ratios and tolerances are textbook values fixed in `qse/analysis/harmonics.py` before the run and will not be
changed after seeing the results. Hikkake follows the textbook definition (inside bar, false break, close through the
opposite side within 3 bars).

If no strategy meets the criteria, no 5m strategy is labelled as proven; 5m signals stay marked as unproven / observation.
Combining strategies is only considered among proven ones.
