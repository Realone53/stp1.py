# Entry at the zone's near edge + targets further in front of the obstacle

Question (from a live ZEC signal): price touched the near edge of the entry zone (879.96) but not the
preferred entry (877.43), then rallied to 897.00 and missed TP1 (898.17) by 1.17. Would "enter at the
zone edge" and "put the target further in front of the resistance" make the signals better?

Test: 2026-08-01 .. 2026-11-25, same 30-symbol pool and daily TOP-20 as `reports/wf_v2`, current code
(incl. the 8% cost-to-risk gate). Phase 1 was run twice: `planning.entry.proximal_bias` 0 (current) and
1.0 (limit at the zone's near edge). Each run also managed every published signal with targets pulled
0.15 / 0.30 ATR closer (shadow copies, same entries). Tools: `tools/exit_study.py --variants`,
`tools/entry_edge_compare.py`.

## Portfolio policy (score >= B, all portfolio rules), filled trades

| entry | period | published | filled | fill rate | TP1 rate | mean R [95% CI] |
|---|---|---|---|---|---|---|
| preferred (current) | Aug-Sep | 1173 | 760 | 0.65 | 0.367 | -0.137 [-0.205, -0.070] |
| preferred (current) | Oct-Nov | 1306 | 830 | 0.64 | 0.395 | -0.109 [-0.177, -0.043] |
| preferred (current) | full | 2479 | 1590 | 0.64 | 0.382 | **-0.122** [-0.174, -0.075] |
| zone near edge | Aug-Sep | 1284 | 864 | 0.67 | 0.358 | -0.154 [-0.217, -0.093] |
| zone near edge | Oct-Nov | 1362 | 882 | 0.65 | 0.399 | -0.121 [-0.185, -0.056] |
| zone near edge | full | 2651 | 1751 | 0.66 | 0.377 | **-0.138** [-0.180, -0.092] |

## Why: matched setups (same symbol, direction, strategy and setup time; all published candidates)

| group | n | mean R | TP1 rate |
|---|---|---|---|
| filled with both entries — preferred entry | 21,970 | -0.128 | 0.417 |
| filled with both entries — edge entry | 21,970 | -0.192 | 0.399 |
| paired difference (edge - preferred) | 21,970 | **-0.065** [-0.069, -0.060] | |
| filled **only** with the edge entry (the ZEC case: edge touched, preferred not) | 3,047 | **+0.439** | 0.687 |
| filled only with the preferred entry | 1,031 | +0.601 | |

The observation is real: setups where price only touched the zone edge and turned did very well
(+0.44R, TP1 69%). But a rule cannot pick only those in advance: with the limit at the edge, every
setup where price continues deeper into the zone is entered at a worse price with a larger risk, which
costs 0.065R on each of ~22k trades — more than the extra fills earn. Net: slightly worse.

## Targets further in front of the obstacle (paired, same entries)

| entry | target pull | TP1 rate | mean R | paired diff [95% CI] |
|---|---|---|---|---|
| preferred | 0 (current) | 38.2% | -0.122 | — |
| preferred | 0.15 ATR | 39.3% | -0.133 | -0.007 [-0.018, +0.005] |
| preferred | 0.30 ATR | 42.1% | -0.126 | +0.013 [-0.006, +0.033] |
| edge | 0 | 37.7% | -0.138 | — |
| edge | 0.15 ATR | 39.3% | -0.151 | -0.000 [-0.011, +0.011] |
| edge | 0.30 ATR | 42.4% | -0.130 | +0.011 [-0.005, +0.028] |

A closer target is hit more often (+4 points TP1 at 0.30 ATR) but pays less each time; the expectancy
does not change measurably (the same result as the 8-week exit study).

## Conclusion

Neither change creates an edge; both trade one kind of outcome for another. Defaults stay
(`planning.entry.proximal_bias: 0`, `planning.targets.front_run_atr: 0.08`). Both are configurable for
users who prefer more fills or more frequent (smaller) TP1 hits, knowing the measured expectancy is the
same or slightly worse.
