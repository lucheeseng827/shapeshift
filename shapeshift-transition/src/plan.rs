//! Which ranges a run reads: every partition's first and last range, and the rest at random
//! from a seed, so the same seed over the same bounds is the same plan.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::log::TopicPartition;

/// Why a range is in the plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Why {
    /// A partition's first range: where a copy began.
    Head,
    /// A partition's last range: where a copy is still arriving.
    Tail,
    /// Drawn at random.
    Sample,
    /// The last records before the mark, read once the old side was found fenced.
    Mark,
    /// One range asked again by hand (`--only`), outside a run.
    Asked,
}

/// Offsets `from..to` of one partition, on the old side.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Range {
    pub tp: TopicPartition,
    pub from: i64,
    pub to: i64,
    pub why: Why,
}

impl Range {
    /// A range's name in the journal.
    pub fn id(&self) -> String {
        format!(
            "{}/{}/{}-{}",
            self.tp.topic, self.tp.partition, self.from, self.to
        )
    }
}

/// The ranges of one run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    pub ranges: Vec<Range>,
    /// Whether the ranges cover every offset both sides hold.
    pub complete: bool,
}

/// SplitMix64: a small generator whose whole state is the seed.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed)
    }
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    /// A number below `n` (which is not 0), without the bias of a plain remainder.
    pub fn below(&mut self, n: u64) -> u64 {
        let zone = u64::MAX - (u64::MAX % n);
        loop {
            let x = self.next_u64();
            if x < zone {
                return x % n;
            }
        }
    }
}

/// Plan the ranges over `overlaps`: for each partition, the offsets `lo..hi` both sides hold.
///
/// A partition is cut into chunks of `range` offsets from `lo`. Its first and last chunk are
/// always read. The rest of the budget (`records / range` chunks in all) is drawn without
/// repeats, each chunk as likely as any other. When the budget covers every chunk, the plan
/// is complete.
pub fn plan(overlaps: &[(TopicPartition, i64, i64)], records: u64, range: u64, seed: u64) -> Plan {
    let range = range.max(1) as i64;
    let chunks = |lo: i64, hi: i64| -> u64 {
        if hi <= lo {
            0
        } else {
            ((hi - lo + range - 1) / range) as u64
        }
    };
    let chunk = |tp: &TopicPartition, lo: i64, hi: i64, i: u64, why: Why| Range {
        tp: tp.clone(),
        from: lo + i as i64 * range,
        to: (lo + (i as i64 + 1) * range).min(hi),
        why,
    };

    let mut ranges = BTreeSet::new();
    // The chunks between a partition's first and last, as (start of this partition's run in
    // the whole, how many).
    let mut middles = Vec::new();
    let mut total_middle = 0u64;
    for (tp, lo, hi) in overlaps {
        let n = chunks(*lo, *hi);
        if n == 0 {
            continue;
        }
        ranges.insert(chunk(tp, *lo, *hi, 0, Why::Head));
        if n > 1 {
            ranges.insert(chunk(tp, *lo, *hi, n - 1, Why::Tail));
        }
        let middle = n.saturating_sub(2);
        middles.push((tp, *lo, *hi, total_middle, middle));
        total_middle += middle;
    }

    let budget = records.div_ceil(range as u64);
    let want = budget.saturating_sub(ranges.len() as u64).min(total_middle);
    let complete = want == total_middle;
    let pick = |ranges: &mut BTreeSet<Range>, g: u64| {
        let at = middles.partition_point(|m| m.3 + m.4 <= g);
        let (tp, lo, hi, first, _) = middles[at];
        ranges.insert(chunk(tp, lo, hi, g - first + 1, Why::Sample));
    };
    if complete {
        for g in 0..total_middle {
            pick(&mut ranges, g);
        }
    } else {
        let mut rng = Rng::new(seed);
        let mut chosen = BTreeSet::new();
        while (chosen.len() as u64) < want {
            let g = rng.below(total_middle);
            if chosen.insert(g) {
                pick(&mut ranges, g);
            }
        }
    }
    Plan {
        ranges: ranges.into_iter().collect(),
        complete,
    }
}

/// What a clean sample of `compared` records shows: with 95% confidence, fewer than one
/// record in the returned number differs. (If one in M were wrong, a sample of R would hold a
/// wrong one with probability 1 − e^(−R/M), which is 95% at R = 3M.)
pub fn one_in(compared: u64) -> Option<u64> {
    (compared >= 3).then_some(compared / 3)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tp(p: i32) -> TopicPartition {
        TopicPartition::new("t", p)
    }

    #[test]
    fn the_same_seed_is_the_same_plan_and_another_seed_is_another() {
        let o = vec![(tp(0), 0, 100_000), (tp(1), 50, 60_050)];
        let a = plan(&o, 10_000, 1_000, 42);
        assert_eq!(a, plan(&o, 10_000, 1_000, 42));
        assert_ne!(a.ranges, plan(&o, 10_000, 1_000, 43).ranges);
        assert_eq!(a.ranges.len(), 10);
        assert!(!a.complete);
    }

    #[test]
    fn every_partition_gets_its_first_and_last_range_whatever_the_budget() {
        let o = vec![(tp(0), 0, 10_000), (tp(1), 500, 3_250), (tp(2), 7, 9)];
        let p = plan(&o, 1, 1_000, 1);
        let got: Vec<(i32, i64, i64, Why)> = p
            .ranges
            .iter()
            .map(|r| (r.tp.partition, r.from, r.to, r.why))
            .collect();
        assert_eq!(
            got,
            vec![
                (0, 0, 1_000, Why::Head),
                (0, 9_000, 10_000, Why::Tail),
                (1, 500, 1_500, Why::Head),
                (1, 2_500, 3_250, Why::Tail),
                (2, 7, 9, Why::Head),
            ]
        );
    }

    #[test]
    fn ranges_never_overlap_and_stay_inside_the_overlap() {
        let o = vec![(tp(0), 10, 54_321), (tp(1), 0, 999)];
        for seed in 0..20 {
            let p = plan(&o, 20_000, 500, seed);
            for w in p.ranges.windows(2) {
                if w[0].tp == w[1].tp {
                    assert!(w[0].to <= w[1].from, "{:?} then {:?}", w[0], w[1]);
                }
            }
            for r in &p.ranges {
                let (_, lo, hi) = o.iter().find(|x| x.0 == r.tp).unwrap();
                assert!(*lo <= r.from && r.from < r.to && r.to <= *hi);
            }
        }
    }

    #[test]
    fn a_budget_past_the_whole_reads_the_whole() {
        let o = vec![(tp(0), 0, 2_500), (tp(1), 0, 0)];
        let p = plan(&o, 1_000_000, 1_000, 9);
        assert!(p.complete);
        let covered: i64 = p.ranges.iter().map(|r| r.to - r.from).sum();
        assert_eq!(covered, 2_500);
    }

    #[test]
    fn the_draw_is_even() {
        // 100 chunks, 20 drawn besides the two ends, over many seeds: each middle chunk is
        // drawn about as often as any other.
        let o = vec![(tp(0), 0, 100_000)];
        let mut hits = vec![0u32; 100];
        for seed in 0..2_000 {
            for r in plan(&o, 22_000, 1_000, seed).ranges {
                hits[(r.from / 1_000) as usize] += 1;
            }
        }
        assert_eq!((hits[0], hits[99]), (2_000, 2_000));
        let (lo, hi) = (
            hits[1..99].iter().min().unwrap(),
            hits[1..99].iter().max().unwrap(),
        );
        // Each is drawn 20/98 of the time: about 408 of 2,000.
        assert!(*lo > 330 && *hi < 490, "{lo}..{hi}");
    }

    #[test]
    fn the_bound_is_a_third_of_what_was_compared() {
        assert_eq!(one_in(300_000), Some(100_000));
        assert_eq!(one_in(2), None);
    }
}
