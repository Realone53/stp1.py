"""Apply the pre-registered selection rule to the development folds (dev_results.json)."""
import json
import sys

res = json.load(open(sys.argv[1]))
folds = ["dev", "h1", "h2"]
base = "V0|1.5"
cands = ["V1|1.5", "V2|1.5", "V3|1.5", "V4", "V5", "V6"]
out = {}
for v in cands:
    tr = sum(res[f][v]["trades"] for f in folds)
    pooled = sum(res[f][v]["avg_r"] * res[f][v]["trades"] for f in folds) / tr
    days = sum(res[f][base]["trades"] / res[f][base]["trades_per_day"] for f in folds)
    spd = sum(res[f][v]["signals_per_day"] * res[f][base]["trades"] / res[f][base]["trades_per_day"] for f in folds) / days
    better = {f: res[f][v]["avg_r"] > res[f][base]["avg_r"] for f in folds}
    ok = spd >= 25 and all(better.values())
    out[v] = {"pooled_avg_r": pooled, "signals_per_day": spd, "better_than_V0": better, "eligible": ok}
    print(f"{v:8s} pooled {pooled:+.4f}  signals/day {spd:5.1f}  better than V0 in {[f for f in folds if better[f]]}  "
          f"eligible {ok}")
tr = sum(res[f][base]["trades"] for f in folds)
print(f"V0       pooled {sum(res[f][base]['avg_r'] * res[f][base]['trades'] for f in folds) / tr:+.4f}")
el = [v for v in cands if out[v]["eligible"]]
chosen = max(el, key=lambda v: out[v]["pooled_avg_r"]) if el else "V0|1.5"
print("chosen:", chosen)
json.dump({"selection": out, "chosen": chosen}, open(sys.argv[2], "w"), indent=1)
