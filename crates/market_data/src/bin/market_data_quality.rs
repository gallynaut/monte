//! Streaming observation helper for monte.market_data.quality. One feed per
//! invocation so a broken archive cannot suppress diagnostics for other feeds.
use anyhow::Result;
use monte_core::InstrumentId;
use monte_engine::MarketDataEngine;
use monte_market_data::replay::{
    CONTINUOUS_REPLAY_WINDOW_NS, HistoricalMarketDataReader, HistoricalReplayRun,
};
use monte_signals::SignalRegistry;
use serde::Deserialize;
use serde_json::{Value, json};
use std::path::PathBuf;

#[derive(Deserialize)]
struct Request {
    root: PathBuf,
    fallback: Option<PathBuf>,
    colo: String,
    instrument: String,
    start_ns: u64,
    end_ns: u64,
    gap_ns: u64,
    flat_ns: u64,
    scalar: bool,
}

#[derive(Default)]
struct Run {
    start: u64,
    top: Option<[f64; 4]>,
    trades: usize,
    packets: usize,
    books: usize,
    clock_changes: usize,
    clock: Option<u64>,
    snapshots: usize,
}

impl Run {
    fn close(&self, end: u64, threshold: u64, issues: &mut Vec<Value>) {
        if end <= self.start || (self.top.is_some() && end - self.start < threshold) {
            return;
        }
        issues.push(json!({
            "kind": if self.top.is_some() {"unchanged_bbo"} else {"invalid_book"},
            "start_ns":self.start,"end_ns":end,"bbo":self.top,"trades":self.trades,
            "packets":self.packets,"book_updates":self.books,"clock_changes":self.clock_changes,
            "snapshots":self.snapshots
        }));
    }
}

fn main() -> Result<()> {
    let q: Request = serde_json::from_reader(std::io::stdin())?;
    let id = InstrumentId::from(q.instrument.as_str());
    let reader = HistoricalMarketDataReader::new(Some(q.root))?
        .with_target_colo(Some(q.colo))
        .with_fallback_market_data_root(q.fallback);
    let replay = HistoricalReplayRun::new(reader, [id.clone()], q.start_ns, q.end_ns)?
        .with_end_coverage_required();
    let mut stream = replay.load_continuous_packet_stream(CONTINUOUS_REPLAY_WINDOW_NS)?;
    let mut engine =
        MarketDataEngine::from_signal_configs(&[], [id.clone()], &SignalRegistry::new())?;
    let mut issues = Vec::new();
    let mut moves = Vec::new();
    let mut last = q.start_ns;
    let mut count = 0u64;
    let mut changes = 0u64;
    let mut delayed = None;
    let mut run = Run {
        start: last,
        ..Run::default()
    };
    for packet in stream.by_ref() {
        // Replay can emit seed history before the requested window. Apply
        // it, but never charge its duration or trades to this dataset.
        let seed = packet.timestamp() < q.start_ns;
        let t = packet.timestamp().max(q.start_ns);
        if t >= q.end_ns {
            continue;
        }
        if t < last {
            issues.push(json!({"kind":"time_regression","start_ns":t,"end_ns":last}));
            continue;
        }
        let updates = packet.updates();
        if q.scalar
            && !updates.iter().any(|u| {
                u.as_scalar_update()
                    .is_some_and(|s| s.value.is_some_and(f64::is_finite))
            })
        {
            continue;
        }
        if t - last > q.gap_ns {
            issues.push(json!({"kind":"packet_gap","start_ns":last,"end_ns":t}));
        }
        last = t;
        if count == 0 && run.top.is_none() {
            // Silence before the first packet is covered by the gap check.
            run.start = t;
        }
        count += u64::from(!seed);
        if q.scalar {
            continue;
        }
        let trades = updates
            .iter()
            .filter(|u| u.as_trade_update().is_some())
            .count();
        let books = updates.iter().filter(|u| u.updates_book()).count();
        let snapshots = updates
            .iter()
            .filter(|u| u.as_book_snapshot().is_some())
            .count();
        let clock = updates
            .iter()
            .rev()
            .filter(|u| u.updates_book())
            .find_map(|u| u.header.venue_timestamp_ns.or(u.header.source_sequence));
        // A reconnect can replay a backlog on a fresh receive clock.
        if !seed
            && let Some(venue) = updates
                .iter()
                .filter(|u| u.updates_book())
                .filter_map(|u| u.header.venue_timestamp_ns)
                .max()
        {
            if t.saturating_sub(venue) > q.gap_ns {
                delayed.get_or_insert((t, venue));
            } else if let Some((start, stamp)) = delayed.take() {
                issues.push(json!({"kind":"stale_book_packet","start_ns":start,"end_ns":t,"venue_ns":stamp}));
            }
        }
        engine.on_packet(packet);
        engine.on_before_end_of_packet();
        engine.on_after_packet();
        let feed = engine.feeds.get(&id).unwrap();
        let top = feed
            .best_bid()
            .zip(feed.best_ask())
            .map(|(b, a)| [b.price, b.quantity, a.price, a.quantity])
            .filter(|x| {
                feed.is_valid() && x[0] < x[2] && x.iter().all(|v| v.is_finite() && *v > 0.)
            });
        if top != run.top {
            if !seed && let (Some(a), Some(b)) = (run.top, top) {
                changes += 1;
                if (a[0] != b[0] || a[2] != b[2])
                    && moves.last().is_none_or(|prev| t - prev >= 1_000_000_000)
                {
                    moves.push(t);
                }
            }
            run.close(t, q.flat_ns, &mut issues);
            run = Run {
                start: t,
                top,
                ..Run::default()
            };
        }
        if seed {
            continue;
        }
        run.trades += trades;
        run.books += books;
        run.snapshots += snapshots;
        run.packets += 1;
        if clock.is_some() && run.clock != clock {
            run.clock_changes += 1;
            run.clock = clock;
        }
    }
    stream.take_error()?;
    if let Some((start, stamp)) = delayed {
        issues.push(
            json!({"kind":"stale_book_packet","start_ns":start,"end_ns":q.end_ns,"venue_ns":stamp}),
        );
    }
    if !q.scalar {
        run.close(q.end_ns, q.flat_ns, &mut issues)
    }
    if count == 0 || q.end_ns - last > q.gap_ns {
        issues.push(json!({"kind":"packet_gap","start_ns":last,"end_ns":q.end_ns}));
    }
    println!(
        "{}",
        json!({"issues":issues,"moves":moves,"packets":count,"changes":changes,"spans":replay.provenance().get(&id)})
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_threshold_and_invalid_intervals() {
        let mut issues = Vec::new();
        let run = Run {
            start: 17,
            top: Some([100., 3., 101., 2.]),
            snapshots: 5,
            ..Run::default()
        };
        run.close(116, 100, &mut issues);
        assert!(issues.is_empty());
        run.close(117, 100, &mut issues);
        assert_eq!(issues[0]["kind"], "unchanged_bbo");
        assert_eq!(issues[0]["snapshots"], 5);
        Run::default().close(1, 100, &mut issues);
        assert_eq!(issues[1]["kind"], "invalid_book");
    }
}
