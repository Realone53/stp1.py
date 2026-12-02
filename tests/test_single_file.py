"""The generated single-file build (stp1.py) must be current and behave exactly like the package."""

import asyncio
import importlib.util
import subprocess
import sys

import pytest

from conftest import ROOT, TICK, make_history

SINGLE = ROOT / "stp1.py"


@pytest.fixture(scope="module")
def stp1():
    spec = importlib.util.spec_from_file_location("stp1", SINGLE)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["stp1"] = mod
    spec.loader.exec_module(mod)
    return mod


def test_bundle_is_up_to_date():
    r = subprocess.run([sys.executable, str(ROOT / "tools" / "build_single_file.py"), "--check"], capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr


def test_cli_runs(tmp_path):
    r = subprocess.run([sys.executable, str(SINGLE), "--help"], capture_output=True, text=True, cwd=tmp_path)
    assert r.returncode == 0 and "backtest" in r.stdout and "live" in r.stdout
    r = subprocess.run([sys.executable, str(SINGLE), "model", "list"], capture_output=True, text=True, cwd=tmp_path)
    assert r.returncode == 0 and "active model" in r.stdout


def _plans(ns, data, n_max=400):
    """Run the analysis+pipeline over the fixture using the classes of module ``ns``."""
    cfg = ns.AppConfig()
    hist = make_history(data, "BTCUSDT")
    hist = ns.SymbolHistory(hist.symbol, {ns.Timeframe(tf.value): a for tf, a in hist.klines.items()},
                            [ns.DerivativesSnapshot(d.ts, d.open_interest, d.open_interest_value, d.top_trader_ls_ratio,
                                                    d.global_ls_ratio) for d in hist.metrics], [])
    sd = ns.SymbolData.create(ns.SymbolInfo("BTCUSDT", TICK["BTCUSDT"], 0.001), cfg.analysis)
    feed = ns.ReplayFeed(hist, sd)
    feed.warm_until(int(data["start"][0]))
    cb = ns.ContextBuilder(cfg)
    pipe = ns.SignalPipeline(cfg, cb)
    out = []
    n = 0
    for ts, closed in feed.iter_steps():
        if ns.Timeframe.M5 not in closed:
            continue
        ctx = cb.build(sd)
        if ctx is None:
            continue
        n += 1
        for p in pipe.evaluate(ctx, score_floor=0).plans:
            out.append((p.setup.ts, p.setup.strategy, p.direction.value, round(p.entry.preferred, 6), round(p.stop.price, 6),
                        tuple(round(t.price, 6) for t in p.targets), round(p.score.total, 6)))
        if n >= n_max:
            break
    return out


def test_single_file_matches_package(stp1, fixture_data):
    import types

    import qse.backtest.feed as feed_m
    import qse.config as cfg_m
    import qse.core.context as ctx_m
    import qse.core.pipeline as pipe_m
    import qse.data.symbol_data as sd_m
    import qse.models as models_m

    pkg = types.SimpleNamespace(AppConfig=cfg_m.AppConfig, SymbolHistory=feed_m.SymbolHistory, ReplayFeed=feed_m.ReplayFeed,
                                Timeframe=models_m.Timeframe, DerivativesSnapshot=models_m.DerivativesSnapshot,
                                SymbolData=sd_m.SymbolData, SymbolInfo=models_m.SymbolInfo, ContextBuilder=ctx_m.ContextBuilder,
                                SignalPipeline=pipe_m.SignalPipeline)
    a = _plans(pkg, fixture_data)
    b = _plans(stp1, fixture_data)
    assert a and a == b


def test_single_file_persistence_and_lifecycle(stp1, tmp_path):
    from test_lifecycle import T0

    async def run():
        cfg = stp1.AppConfig()
        d = stp1.Direction.LONG
        setup = stp1.Setup("TESTUSDT", d, "fvg_continuation", "T", T0, 1, stp1.Zone(99.8, 100.2, "fvg"), 99.1, "x", "t",
                           stp1.ConfirmationPolicy.PREFERRED, [], meta={"tick": 0.01})
        e = stp1.EntryPlan(100.0, 99.8, 100.2, None, "t", 99.0, stp1.ExecutionType.LIMIT, 0.0, 1.0)
        st = stp1.StopPlan(99.0, 1.0, 1.0, 99.0, "r", 0.1, 1.0)
        tg = [stp1.TargetLevel(101.5, 1.5, 1.5, 1.3, "x")]
        rk = stp1.RiskMetrics(0.02, 0.02, 0.05, 0.0, 0.01, 0.0, 1.05, [1.5], [1.3], [1.0], 0.4, [], "prior", 0.1, 1.2, 0.5, 100, 1)
        plan = stp1.TradePlan(setup, e, st, tg, rk, stp1.ScoreCard(70, stp1.Grade.B, {}, [], [], 60), "T")
        tr = stp1.SignalTracker(cfg)
        sig = tr.create(plan, T0)
        tr.publish(sig, T0, "x")
        tr.on_bar(sig, T0, 100.3, 100.35, 99.9, 100.2)
        db = stp1.Database(str(tmp_path / "s.sqlite3"))
        await db.init()
        await db.save_signal(sig, sig.events)
        rows = await db.load_active()
        await db.close()
        return sig, rows

    sig, rows = asyncio.run(run())
    assert rows and rows[0].state is stp1.SignalState.ENTRY_FILLED and rows[0].plan.targets[0].price == 101.5


@pytest.mark.timeout(120)
def test_single_file_live_engine(stp1, fixture_data, tmp_path):
    import test_live_e2e as e2e

    e2e_app = e2e.LiveApp
    try:
        e2e.LiveApp = stp1.LiveApp
        e2e.AppConfig = stp1.AppConfig
        e2e.run_live_e2e(fixture_data, tmp_path, "builtin")
    finally:
        e2e.LiveApp = e2e_app
        import qse.config

        e2e.AppConfig = qse.config.AppConfig


def test_single_file_is_self_contained(tmp_path):
    """Copied alone into an empty directory, stp1.py runs and uses its embedded validated model."""
    import shutil

    shutil.copy(SINGLE, tmp_path / "stp1.py")
    code = ("import importlib.util,sys;s=importlib.util.spec_from_file_location('stp1','stp1.py');m=importlib.util.module_from_spec(s);"
            "sys.modules['stp1']=m;s.loader.exec_module(m);r=m.ModelRegistry('models');x=r.load_active();"
            "print(type(x).__name__, getattr(x,'n_train',0), r.active_version())")
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, cwd=tmp_path)
    assert r.returncode == 0, r.stderr
    name, n, ver = r.stdout.split()
    assert name == "CalibratedModel" and int(n) > 1000 and ver.startswith("embedded:")
    r = subprocess.run([sys.executable, "stp1.py", "--help"], capture_output=True, text=True, cwd=tmp_path)
    assert r.returncode == 0
    # writing a (smaller, non-activated) model must keep the embedded model active, not fall back to the prior
    code2 = code.replace("x=r.load_active();", "e=r.load_active();e.version='tiny';r.save(e,{},activate=False);x=r.load_active();")
    r = subprocess.run([sys.executable, "-c", code2], capture_output=True, text=True, cwd=tmp_path)
    assert r.returncode == 0, r.stderr
    name, n, ver = r.stdout.split()
    assert name == "CalibratedModel" and not ver.startswith("embedded:") and ver != "tiny" and ver != "None"
