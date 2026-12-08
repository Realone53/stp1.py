"""Pre-registered H0 decision for the chosen variant (reports/combo_research/preregistration.md).

    python decide.py <work dir with h0_full.pkl> <selection.json> <out json>
"""
import json
import pickle
import sys

import numpy as np

DAYMS = 86_400_000
res = pickle.load(open(f"{sys.argv[1]}/h0_full.pkl", "rb"))
chosen = json.load(open(sys.argv[2]))["chosen"]
base = "V0|1.5"


def per_day(v):
    t, r = np.array(res[v]["_t"], np.int64), np.array(res[v]["_r"])
    return t // DAYMS, r


c, b = res[chosen], res[base]
dc, rc = per_day(chosen)
db, rb = per_day(base)
days = np.unique(np.concatenate([dc, db]))
ix = {d: i for i, d in enumerate(days)}
sc, nc = np.bincount([ix[d] for d in dc], weights=rc, minlength=days.size), np.bincount([ix[d] for d in dc], minlength=days.size)
sb, nb = np.bincount([ix[d] for d in db], weights=rb, minlength=days.size), np.bincount([ix[d] for d in db], minlength=days.size)
rng = np.random.default_rng(7)
pick = rng.integers(0, days.size, size=(4000, days.size))
diff = sc[pick].sum(1) / nc[pick].sum(1) - sb[pick].sum(1) / nb[pick].sum(1)
p_better = float(np.mean(diff > 0))
profit = c["avg_r"] > 0 and c["ci"][0] > 0 and c["signals_per_day"] >= 25 and c["trades"] >= 1000
better = c["avg_r"] > b["avg_r"] and p_better >= 0.90 and c["signals_per_day"] >= 25
out = {"chosen": chosen, "h0": {k: v for k, v in c.items() if not k.startswith("_")},
       "baseline_V0": {k: v for k, v in b.items() if not k.startswith("_")},
       "diff_avg_r": c["avg_r"] - b["avg_r"], "p_diff_gt_0": p_better,
       "diff_ci": [float(np.quantile(diff, 0.025)), float(np.quantile(diff, 0.975))],
       "profit_evidence": profit, "better_than_V0": better,
       "decision": "profit evidence" if profit else "better than V0 (still experimental)" if better else "no change"}
print(json.dumps(out, indent=1))
json.dump(out, open(sys.argv[3], "w"), indent=1)
