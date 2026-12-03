import numpy as np

from qse.config import AppConfig
from qse.learning.drift import CusumDetector
from qse.learning.model import LogisticModel, auc
from qse.models import DataQuality, Evidence, Grade
from qse.planning.risk import expected_value
from qse.scoring.scorer import Scorer


def test_duplicate_information_counts_once_and_features_are_discounted():
    sc = Scorer(AppConfig().scoring)
    a = sc.score([Evidence("structure", "k1", 0.8, "a")], 60)
    b = sc.score([Evidence("structure", "k1", 0.8, "a"), Evidence("structure", "k1", 0.8, "a again")], 60)
    assert abs(a.total - b.total) < 1e-9
    one = sc.score([Evidence("order_flow", "x", 0.6, "x", DataQuality.REAL_TICK, ("f",))], 60)
    two = sc.score([Evidence("order_flow", "x", 0.6, "x", DataQuality.REAL_TICK, ("f",)),
                    Evidence("order_flow", "y", 0.6, "y", DataQuality.REAL_TICK, ("f",))], 60)
    indep = sc.score([Evidence("order_flow", "x", 0.6, "x", DataQuality.REAL_TICK, ("f",)),
                      Evidence("order_flow", "y", 0.6, "y", DataQuality.REAL_TICK, ("g",))], 60)
    assert one.total < two.total < indep.total


def test_bar_level_flow_capped_and_grades():
    cfg = AppConfig().scoring
    sc = Scorer(cfg)
    ev = [Evidence("order_flow", f"k{i}", 1.0, "x", DataQuality.REAL_BAR) for i in range(5)]
    s = sc.score(ev, 60)
    assert s.group_points["order_flow"] <= cfg.weights["order_flow"] * cfg.bar_level_flow_cap + 1e-9
    assert sc.grade(85, 60) is Grade.A_PLUS and sc.grade(61, 60) is Grade.B and sc.grade(55, 60) is Grade.C
    assert sc.grade(30, 60) is Grade.REJECT


def test_expected_value_partial_exits():
    ev, win = expected_value([1.0], [1.0], 0.5, [], 0.0)
    assert abs(ev) < 1e-12
    ev2, _ = expected_value([1.0, 2.0], [0.5, 0.5], 0.5, [1.0], 0.0)
    assert ev2 > ev


def test_logistic_learns_signal():
    rng = np.random.default_rng(3)
    X = rng.normal(size=(2000, 3))
    p = 1 / (1 + np.exp(-(1.5 * X[:, 0] - 1.0 * X[:, 1])))
    y = (rng.random(2000) < p).astype(float)
    m = LogisticModel(l2=1.0).fit(X, y)
    pred = 1 / (1 + np.exp(-m.predict_logit(X)))
    assert auc(pred, y) > 0.75
    assert m.w[0] > 0 > m.w[1]


def test_cusum_detects_degradation_not_noise():
    rng = np.random.default_rng(0)
    det = CusumDetector(k=0.12, h=10.0, min_samples=30)
    assert not any(det.update(0.5, float(rng.random() < 0.5)) for _ in range(2000))  # calibrated: no alarm
    det.reset()
    hits = [det.update(0.55, float(rng.random() < 0.20)) for _ in range(200)]  # predicts 55%, reality 20%
    assert any(hits) and hits.index(True) < 120


def test_expected_value_with_profit_protection():
    from qse.planning.risk import Protection, protection_from_config

    cfg = AppConfig().planning.risk
    assert protection_from_config(cfg, 2.0, 0.95, -0.02, -0.05) is None  # off by default
    cfg.be_trigger_r = 1.0
    prot = protection_from_config(cfg, 2.0, 0.95, -0.02, -0.05)
    assert prot == Protection(1.0, 2.0, -0.05, 0.0, 0.0)
    # driftless, cost-free: P(TP1 before stop) = R/(R+D) = 1/3 -> EV 0 with or without protection
    ev_np, _ = expected_value([2.0], [1.0], 1 / 3, [], 0.0)
    ev, _ = expected_value([2.0], [1.0], 1 / 3, [], 0.0, Protection(1.0, 2.0, 0.0))
    assert abs(ev_np) < 1e-12 and abs(ev) < 1e-12  # a fair game stays fair: protection reshapes outcomes only
    ev_s, _ = expected_value([2.0], [1.0], 1 / 3, [], 0.0, Protection(1.0, 2.0, 0.0, 0.5, 1.0))
    assert abs(ev_s) < 1e-12
    # with an edge (p1 above the driftless odds) protection keeps a positive EV positive
    assert expected_value([2.0], [1.0], 0.45, [], 0.0, Protection(1.0, 2.0, 0.0))[0] > 0
    cfg.be_trigger_r, cfg.scale_out_r = 0.0, 1.0
    s = protection_from_config(cfg, 2.0, 1.0, 0.0, 0.0)
    assert s.trigger_r == 1.0 and s.scale_frac == 0.5 and s.scale_r_net == 1.0
