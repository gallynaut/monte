from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import struct
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from monte.market_data import quality as q
from tests.fixtures.market_data.external import generate_synthetic as avro

S = q.SECOND
ROOT = Path("tests/fixtures/market_data")
BIN = Path(os.environ.get("CARGO_TARGET_DIR", "target")) / "debug/market_data_quality"
NAME = "EXT_SYNTH.MONUSDC"


class QualityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        subprocess.run(["cargo", "build", "--bin", "market_data_quality"], check=True)

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.out = self.root / "output"
        self.start = avro.START_NS
        self.spec = dict(
            primary=str(self.root),
            colo="tok",
            start_ns=self.start,
            end_ns=self.start + 600 * S,
            feeds={NAME: dict(primary="external/ext_synth/monusdc/default", asset="MON")},
        )

    def write(self, *, quantities=False, trades=False, invalid=False, gap=False):
        for offset in (0, 300):
            rows = []
            for i in range(offset, offset + 300, 10):
                if gap and 100 <= i < 200:
                    continue
                updates = [
                    avro._book_snapshot([(99, 1 + i if quantities else 1)], [] if invalid and i == 300 else [(101, 1)])
                ]
                if trades:
                    updates.append(avro._trade_update("buy", 101, 0.01))
                rows.append(avro._canonical_row(self.start + i * S, "EXT_SYNTH", NAME, "default", i, updates))
            start = self.start + offset * S
            path = self.root / self.spec["feeds"][NAME]["primary"] / "2026/11/23" / f"{start}_{start + 300 * S}.avro"
            avro._write_avro_ocf(
                path, {"market_definition": json.dumps(dict(instrument=NAME, channel="default")).encode()}, rows
            )
        return path

    def stage(self):
        return q.stage(self.spec, self.out, binary=BIN)

    def test_quiet_and_size_changes_across_segments(self):
        self.write()
        result = self.stage()
        self.assertTrue(result["approved"], result)
        (issue,) = result["feeds"][NAME]["issues"]
        self.assertEqual(issue["severity"], "warning")
        self.assertEqual(issue["end_ns"] - issue["start_ns"], 600 * S)
        self.write(quantities=True)
        result = self.stage()
        self.assertEqual(result["feeds"][NAME]["issues"], [])
        self.assertEqual(result["feeds"][NAME]["changes"], 59)

    def test_strict_cli_checks_every_feed_and_no_approval(self):
        self.write(quantities=True)
        self.spec["feeds"]["EXT_SYNTH.MISSING"] = dict(primary="external/ext_synth/missing/default")
        dataset = self.root / "dataset.json"
        dataset.write_text(json.dumps(self.spec))
        with patch("builtins.print"):
            self.assertEqual(q.main([str(dataset), str(self.out), "--strict", "--binary", str(BIN)]), 1)
        report = json.loads((self.out / "report.json").read_text())
        self.assertEqual(report["feeds"][NAME]["changes"], 59)
        self.assertFalse(report["approved"])
        self.assertFalse((self.out / "approved.json").exists())

    def test_invalid_and_gap(self):
        self.write(invalid=True, gap=True)
        result = self.stage()
        self.assertFalse(result["approved"])
        issues = result["feeds"][NAME]["issues"]
        self.assertEqual([x["kind"] for x in q._failures(result["feeds"])], ["packet_gap", "invalid_book"])
        self.assertEqual(issues[1]["severity"], "warning")
        self.assertEqual(issues[2]["start_ns"], self.start + 300 * S)
        self.assertFalse((self.out / "approved.json").exists())

    def test_cache_and_healthy_raw_equivalence(self):
        path = self.write(quantities=True)
        report = self.stage()
        self.assertTrue(report["approved"], report)
        raw = self.root / "raw"
        raw.mkdir()
        (raw / "primary").symlink_to(self.root, target_is_directory=True)
        self.assertEqual(report["feeds"], q._classify(self.spec, q._scan(self.spec, raw, BIN)))
        with patch.object(q, "_scan", side_effect=AssertionError), patch.object(q, "_hash", side_effect=AssertionError):
            self.assertTrue(self.stage()["cached"])
        for change in [dict(end_ns=self.start + 400 * S), dict(thresholds=dict(flat_ns=30 * S))]:
            with self.assertRaises(ValueError):
                q.verify(self.spec | change, self.out)
        with patch.object(q, "VERSION", 2), self.assertRaises(ValueError):
            q.verify(self.spec, self.out)
        path.write_bytes(b"broken")
        with self.assertRaises(ValueError):
            q.verify(self.spec, self.out)
        self.assertFalse(self.stage()["approved"])
        self.assertFalse((self.out / "approved.json").exists())

    def test_sampling_identical_with_macro_across_rotation(self):
        from tests import test_external_scalar_signal_sampling as sampling

        self.spec.update(primary=str(ROOT), end_ns=avro.END_NS)
        self.spec["feeds"]["EXT_SYNTH.MACRO"] = dict(primary="external/ext_synth/macro/default", scalar=True)
        report = self.stage()
        self.assertTrue(report["approved"], report)
        env = q.verify(self.spec, self.out, rehash=True)
        raw = sampling._sample(self.root / "raw.csv")
        with patch.object(sampling, "MARKET_DATA_ROOT", Path(env["MARKET_DATA_ROOT"])):
            self.assertEqual(raw, sampling._sample(self.root / "validated.csv"))

    def test_fresh_packets_frozen_book(self):
        self.write(trades=True)
        result = self.stage()
        self.assertFalse(result["approved"], result)
        (issue,) = result["feeds"][NAME]["issues"]
        self.assertEqual(issue["trades"], 60)
        self.assertEqual(issue["kind"], "unchanged_bbo")

    def test_december_patterns(self):
        for names, start, duration in [
            (["HYPERLIQUID.NEARUSDCP", "HYPERLIQUID.BTCUSDCP", "HYPERLIQUID.ETHUSDCP"], "2026-12-11T05:01:00", 750),
            (["BINANCE.NEARUSDT", "BINANCE.NEARUSDTP"], "2026-12-11T05:01:00", 55140),
            (["LIGHTER.NEARUSDCP"], "2026-12-13T13:01:00", 600),
        ]:
            a = int(q.datetime.fromisoformat(start + "+00:00").timestamp()) * S
            b = a + duration * S
            # Reproduce the timing on canonical archives, independent of
            # any venue parser. Periodic snapshots keep packets fresh.
            self.spec.update(start_ns=a, end_ns=b)
            self.spec["feeds"]["EXT_OTHER.X"] = dict(primary="external/ext_other/x/default", asset="MON")
            for inst, feed in self.spec["feeds"].items():
                rows = []
                for i in range(0, duration, 30):
                    bid = 99 if inst == NAME else 99 + i
                    snap = avro._book_snapshot([(bid, 1)], [(bid + 2, 1)])
                    rows.append(avro._canonical_row(a + i * S, inst.split(".")[0], inst, "default", i, [snap]))
                date = start[:10].replace("-", "/")
                path = self.root / feed["primary"] / date / f"{a}_{b}.avro"
                for previous in path.parent.glob("*.avro"):
                    previous.unlink()
                avro._write_avro_ocf(path, {}, rows)
            report = self.stage()
            self.assertFalse(report["approved"], report)
            (observed,) = report["feeds"][NAME]["issues"]
            self.assertEqual(observed["severity"], "failure")
            self.assertEqual(observed["kind"], "unchanged_bbo")
            self.assertEqual(observed["packets"], duration // 30)
            self.assertEqual(observed["start"], start + ".000000000Z")
            self.assertEqual(observed["end_ns"], b)
            for name in names:
                issue = observed | dict(instrument=name)
                data = {name: dict(issues=[issue])}
                alternate = dict(start_ns=a, end_ns=b, source="tardis_fallback")
                shared = issue | dict(source=["tardis_fallback"], severity="warning", decision="review")
                final = {name: dict(spans=[alternate], issues=[shared] if duration == 600 else [])}
                q._check_repairs(data, final)
                if duration == 600:
                    self.assertTrue(shared["possible_venue_halt"])
                    self.assertEqual(shared["decision"], "reject")
                else:
                    self.assertEqual(issue["decision"], "replaced")

    def test_tardis_repair(self):
        name = "BINANCE.BTCUSDT"
        primary = "binance/spot/events/BTCUSDT"
        alternate = "tardis/binance/events/BTCUSDT"
        a = 1792966931 * S
        b = a + 5 * S
        self.spec = dict(
            primary=str(ROOT),
            fallback=str(self.root),
            colo="tok",
            start_ns=a,
            end_ns=b,
            feeds={name: dict(primary=primary, fallback=alternate)},
            thresholds=dict(gap_ns=S // 100),
        )
        directory = self.root / alternate
        directory.mkdir(parents=True)
        shutil.copy(ROOT / primary / "legacy-market.json", directory)
        self.assertFalse(self.stage()["approved"])
        schema = Path("crates/market_data/schemas/tardis_market_event.avsc").read_bytes()

        lag = 0

        def snapshot(i):
            t = a + i * S // 100
            n = avro._zigzag
            return (
                n(1)
                + n(i)
                + n(t - lag)
                + n(t)
                + avro._avro_string("binance")
                + avro._avro_string("BTCUSDT")
                + n(0)
                + n(1)
                + struct.pack("<dd", 99, 1 + i)
                + n(0)
                + n(1)
                + struct.pack("<dd", 101, 1)
                + n(0)
            )

        path = directory / "2026/10/25" / f"{a}_{b}.avro"
        with patch.object(avro, "_encode_canonical_event", snapshot):
            avro._write_avro_ocf(path, {"avro.schema": schema}, list(range(500)))
        report = self.stage()
        self.assertTrue(report["approved"], str(report)[:1500])
        self.assertEqual(len(report["excluded"]), 1)
        self.assertEqual(report["feeds"][name]["packets"], 500)
        self.assertEqual(report["feeds"][name]["spans"][0]["source"], "tardis_fallback")
        with self.assertRaises(ValueError):
            q.verify(self.spec | dict(colo="fal"), self.out)
        # End primary at an exact alternate snapshot. No pre-boundary
        # snapshot should be counted twice by the combined replay.
        cut = a + 2 * S
        partial = self.root / primary
        day = partial / "2026/10/25"
        day.mkdir(parents=True)
        shutil.copy(ROOT / primary / "legacy-market.json", partial)
        shutil.copy(next((ROOT / primary / "2026/10/25").glob("*.avro")), day / f"{a - S}_{cut}.avro")
        short = self.spec | dict(primary=str(self.root), thresholds={}, end_ns=cut)
        first = q.stage(short, self.root / "first", binary=BIN)
        both = q.stage(short | dict(end_ns=b), self.root / "both", binary=BIN)
        self.assertTrue(both["approved"], both)
        combined = both["feeds"][name]
        self.assertEqual([span["source"] for span in combined["spans"]], ["primary", "tardis_fallback"])
        self.assertEqual(combined["packets"], first["feeds"][name]["packets"] + 300)

        lag = S
        with patch.object(avro, "_encode_canonical_event", snapshot):
            avro._write_avro_ocf(path, {"avro.schema": schema}, list(range(500)))
        report = self.stage()
        self.assertFalse(report["approved"])
        self.assertIn("stale_book_packet", [x["kind"] for x in report["feeds"][name]["issues"]])

    def test_simulation_and_mark_share_approved_view(self):
        from monte.signal_sampling import BookSampler, SignalSampling, SignalSamplingSpec
        from monte.signals import Microprice
        from monte.strategy.simulation import run_strategy_simulation_binary

        fixture = ROOT.parent / "simulations/binance_btcusdt_2026-10-25_222220_222320"
        config = json.loads((fixture / "simulation.json").read_text())
        (name,) = config["instruments"]
        self.spec = dict(
            primary=str(ROOT),
            colo="tok",
            start_ns=config["start_ns"],
            end_ns=config["end_ns"],
            feeds={name: dict(primary="binance/spot/events/BTCUSDT")},
        )
        self.assertTrue(self.stage()["approved"])
        env = q.verify(self.spec, self.out)
        config["market_data_root"] = env["MARKET_DATA_ROOT"]
        config["output"] = {key: str(self.root / Path(path).name) for key, path in config["output"].items()}
        shutil.copy(fixture / "strategy.json", self.root)
        path = self.root / "simulation.json"
        path.write_text(json.dumps(config))
        result = run_strategy_simulation_binary(path, Path.cwd(), env=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        for output in config["output"].values():
            self.assertEqual(Path(output).read_bytes(), (fixture / Path(output).name).read_bytes())

        mark = Microprice(name, exclude_own_orders=True)
        outputs = []
        for i, root in enumerate([str(ROOT.resolve()), env["MARKET_DATA_ROOT"]]):
            csv = self.root / f"marks{i}.csv"
            sampling = SignalSamplingSpec(
                signals=[mark],
                output_signals=[mark],
                samplers=[BookSampler(instrument=name, intra_packet=False)],
                start_ts=config["start_ns"],
                end_ts=config["end_ns"],
                output_path=str(csv),
                output_format="csv",
            )
            SignalSampling.run(sampling, env=env | {"MARKET_DATA_ROOT": root})
            outputs.append(csv.read_bytes())
        self.assertEqual(*outputs)
