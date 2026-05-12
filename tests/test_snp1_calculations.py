"""Birim testleri: SNP1 matematik ve gate mantığı (unittest)."""

import os
import tempfile
import unittest

import snp1 as m


class TestPreAdmissionMtfGate(unittest.TestCase):
    def setUp(self) -> None:
        self.e = m.SNP1()

    def test_below_absolute_floor_rejects(self) -> None:
        ok = self.e._pre_admission_mtf_gate(
            "TEST", {"hotlist_mtf_alignment": 0.10, "regime_alignment": 1}
        )
        self.assertFalse(ok)

    def test_above_floor_accepts(self) -> None:
        ok = self.e._pre_admission_mtf_gate(
            "TEST", {"hotlist_mtf_alignment": 0.20, "regime_alignment": 1}
        )
        self.assertTrue(ok)


class TestPositionSlots(unittest.TestCase):
    def setUp(self) -> None:
        self.e = m.SNP1()

    def test_empty_portfolio(self) -> None:
        self.assertTrue(self.e._position_slot_available("BTCUSDT", "LONG"))


class TestCalculateSlTp(unittest.TestCase):
    def setUp(self) -> None:
        self.e = m.SNP1()

    def test_long_rr_and_caps(self) -> None:
        entry = 100.0
        atr = 0.5
        levels = [{"price": 99.0}]
        r = self.e._calculate_sl_tp("X", "LONG", entry, atr, levels)
        self.assertLessEqual(r["sl_pct"], 0.80)
        self.assertGreaterEqual(r["sl_pct"], 0.20)
        self.assertAlmostEqual(r["risk_reward"], 1.5, places=5)
        self.assertGreaterEqual(r["tp1_pct"] / r["sl_pct"], 1.4)
        self.assertAlmostEqual(r["rr_at_tp1"], 1.5, places=5)

    def test_short_structural_tighter_than_atr(self) -> None:
        entry = 50.0
        atr = 10.0
        levels = [{"price": 50.5}]
        r = self.e._calculate_sl_tp("Y", "SHORT", entry, atr, levels)
        self.assertGreater(r["stop_loss"], entry)


class TestStrictVolume(unittest.TestCase):
    def setUp(self) -> None:
        self.e = m.SNP1()

    def test_hard_reject(self) -> None:
        out = self.e._strict_gate_volume_check("S", 0.35, 0.6)
        self.assertIs(out, False)

    def test_warn_penalty(self) -> None:
        out = self.e._strict_gate_volume_check("S", 0.50, 0.60)
        self.assertIsInstance(out, tuple)
        assert out is not False
        ok, conf = out
        self.assertTrue(ok)
        self.assertLess(conf, 0.60)


class TestExecutionRrFloor(unittest.TestCase):
    def test_learned_respected(self) -> None:
        fd, path = tempfile.mkstemp(suffix=".sqlite")
        os.close(fd)
        try:
            e = m.SNP1(db_path=path)
            e._db_update_adaptive_param(
                "GLOBAL",
                "__GLOBAL__",
                "min_rr_ratio",
                1.55,
                sample_size=1,
                win_rate=0.5,
                avg_r=1.0,
                mode="TEST",
            )
            self.assertAlmostEqual(e._get_execution_rr_floor(), 1.55, places=4)
        finally:
            os.unlink(path)


class TestDetermineExitReason(unittest.TestCase):
    def setUp(self) -> None:
        self.e = m.SNP1()

    def test_timeout_reclassified_sl_long(self) -> None:
        trade = {
            "symbol": "Z",
            "direction": "LONG",
            "stop_loss": 100.0,
            "entry_price": 102.0,
        }
        reason = self.e._determine_exit_reason(trade, 99.0, preliminary="TIMEOUT")
        self.assertEqual(reason, "SL")


class TestOnFillGap(unittest.TestCase):
    def setUp(self) -> None:
        self.e = m.SNP1()

    def test_reject_large_gap(self) -> None:
        sd = {"price": 100.0, "entry_price": 100.0}
        out = self.e._on_fill("A", 101.0, sd)
        self.assertIsNone(out)
        self.assertIn("fill_signal_gap_pct", sd)

    def test_accept_small_gap(self) -> None:
        sd = {"price": 100.0, "entry_price": 100.0}
        out = self.e._on_fill("A", 100.002, sd)
        self.assertIsNotNone(out)


if __name__ == "__main__":
    unittest.main()
