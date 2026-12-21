# Offline market data quality

Stage once before fitting, Signal Sampling or Strategy Simulation. Use Monte's
usual archive tooling to populate local files first. The check never fetches,
writes to a recording, or changes ordinary replay. Use a private output directory
with a single writer. Reports contain local paths and reader errors.

## Stage a dataset

List **every** instrument in the union of the consuming configs, including
leaders, macro inputs, targets and mark feeds. Use the actual replay
`[start_ns, end_ns)` in Unix nanoseconds, starting at initialization **including
warmup**. Split at scheduled session closures and stage each open session
separately. The tool does not infer schedules or dependencies from strategies.

Each path under a feed names a partition relative to its archive root, down to
but excluding `YYYY/MM/DD`. For archives split into snapshot and incremental
partitions, give `primary` a list of both paths. Use default replay channels. Give comparable feeds
on different venues the same optional `asset` label. This minimal
`dataset.json` runs on the checked-in synthetic archive.

```json
{
  "primary": "tests/fixtures/market_data",
  "colo": "tok",
  "start_ns": 1795467540000000000,
  "end_ns": 1795467630000000000,
  "feeds": {
    "EXT_SYNTH.MONUSDC": {"primary": "external/ext_synth/monusdc/default", "asset": "MON"},
    "EXT_SYNTH.MACRO": {"primary": "external/ext_synth/macro/default", "scalar": true}
  }
}
```

```sh
cargo build --release --bin market_data_quality
export PYTHONPATH=src
python3 -m monte.market_data.quality dataset.json stage --strict --binary target/release/market_data_quality
python3 -m monte.market_data.quality dataset.json stage --verify
```

Python 3.10+ and a filesystem supporting symlinks are required. Strict mode
exits nonzero on unresolved failures. Diagnostic mode also prints failures and
writes `report.json`, but only passing datasets get `approved.json`. Warnings
remain visible in the approval. Reader failures cover the whole attempted
range when replay cannot localize them. All issue times include nanosecond UTC
strings. Source spans in the report use Unix nanoseconds.

For local Tardis fallback, add a top-level `"fallback": "/path/to/trds"`
and a feed entry such as

```json
"BINANCE.BTCUSDT": {
  "asset": "BTC",
  "primary": "binance/spot/events/BTCUSDT",
  "fallback": "tardis/binance/events/BTCUSDT"
}
```

Only same-colo (zero shift in Monte's latency table) alternates are eligible.
The existing replay planner handles missing segments, rotation jitter, seed
snapshots and half-open source transitions. For a failure inside a complete
segment the utility removes links to affected **whole segments** in its private
view, then replays the resulting dataset including neighboring transitions.
The alternate must cover the resulting holes. A reader error can require
replacement of the full window. Check `excluded`, `before_repair` and final
`spans` for provenance. A freeze shared by both sources may indicate a venue
halt or a common upstream fault. It stays unresolved. Movement in an independent
same-venue archive supports a recording problem. Neither observation proves
the cause.

## Reuse in a sweep

```python
import json, os, subprocess
from pathlib import Path
from monte.market_data.quality import stage, verify

dataset = json.loads(Path("dataset.json").read_text())
result = stage(dataset, "stage", binary="target/release/market_data_quality")
if not result["approved"]:
    raise RuntimeError("See stage/report.json")
env = os.environ | verify(dataset, "stage")
root = env["MARKET_DATA_ROOT"]
subprocess.run(["target/release/signal_sampling", "--spec", "sampling.json",
                "--market-data-root", root, "--output-path", "samples.csv"], env=env, check=True)
simulation = json.loads(Path("simulation.json").read_text())
simulation["market_data_root"] = root
Path("stage/run.json").write_text(json.dumps(simulation))
subprocess.run(["target/release/strategy_simulation", "--config", "stage/run.json"],
               env=env, check=True)
```

Use matching feed selections and the same replay window in both configs.
Include any required size rules if removing an entire primary recording
would remove its metadata. Sample mark feeds through that same view. For
markouts use the instrument's `Microprice` with `exclude_own_orders: true`.
For debugging, pass the original root and unset fallback in a separate process.

Use the same Monte build and immutable local inputs throughout the sweep.
The key includes detector version, thresholds, range, feed and fallback choices,
and SHA-256 hashes of candidate segments and sidecars including snapshot
lookback. Repeating stage or calling verify checks inventory, file identity,
size, modification and change times and the staged links. Use
`verify(dataset, "stage", rehash=True)` to reread bytes on untrusted storage.
This is a local cache, not a signed attestation. Keep previous view directories
until all their readers finish. Bump the detector version when changing
observation or policy semantics.

## Evidence and limits

- Default `gap_ns` is 60 seconds. Longer silences including edges, no packets,
  book venue times lagging receipt by more than this limit, time reversal,
  replay errors and invalid packet-final books fail. The book
  must be seeded, two-sided, positive, finite and uncrossed. Scalar-only mode
  checks arrival of finite scalar values on the feed, without key-level checks.
- Default `flat_ns` is 300 seconds. Track both prices and both sizes after
  applying the packet to the standard engine. Repeated snapshots or reconnects
  do not reset a run unless the top changes. This allows quiet periods and
  coarse ticks while catching multi-minute outages. A changing size at a flat
  midpoint counts as progress. Deeper levels alone do not.
- An unchanged run fails with at least `trades` (3) prints, or two of three
  indications of activity or staleness. These are at least `peer_moves` (10)
  price changes at least a second apart on one peer, at most one distinct
  book clock observation (venue timestamp or sequence, including missing
  clocks), and a normal rate implying at least 20 top changes during the run
  from at least 20 changes elsewhere in this window. Otherwise it warns.
  A failure means unsuitable for automatic use. Internalized trades, low
  liquidity or missing clocks can mislead this heuristic. A freeze without
  corroboration can remain a warning. Replay can discard raw heartbeats.
- Override positive integer defaults in a top-level or per-feed
  `thresholds` object. For example, use `{"gap_ns": 180000000000}` for a
  sparse macro feed. Calibrate on healthy sessions. Explicit source overrides,
  custom engine seeding policies and non-default channels are outside this
  utility's compatibility scope.
