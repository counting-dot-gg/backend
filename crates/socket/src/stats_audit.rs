use std::collections::{BTreeSet, HashMap};

pub type Tally = HashMap<String, HashMap<String, i64>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Drift {
    pub thread: String,
    pub counter: String,
    pub mirror: i64,
    pub stats: i64,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Report {
    pub threads_checked: usize,
    pub threads_drifted: usize,
    pub missing: i64,
    pub extra: i64,
    pub drifts: Vec<Drift>,
}

pub fn compare(mirror: &Tally, stats: &Tally) -> Report {
    let empty = HashMap::new();
    let threads: BTreeSet<&String> = mirror.keys().chain(stats.keys()).collect();
    let mut report = Report {
        threads_checked: threads.len(),
        ..Report::default()
    };
    for thread in threads {
        let m = mirror.get(thread).unwrap_or(&empty);
        let s = stats.get(thread).unwrap_or(&empty);
        let counters: BTreeSet<&String> = m.keys().chain(s.keys()).collect();
        let mut drifted = false;
        for counter in counters {
            let (want, have) = (
                m.get(counter).copied().unwrap_or(0),
                s.get(counter).copied().unwrap_or(0),
            );
            if want == have {
                continue;
            }
            drifted = true;
            report.missing += (want - have).max(0);
            report.extra += (have - want).max(0);
            report.drifts.push(Drift {
                thread: thread.clone(),
                counter: counter.clone(),
                mirror: want,
                stats: have,
            });
        }
        report.threads_drifted += usize::from(drifted);
    }
    report
        .drifts
        .sort_by_key(|d| std::cmp::Reverse((d.mirror - d.stats).abs()));
    report
}

pub fn bounds_param(bounds: &[(u16, u64)]) -> String {
    let inner: Vec<String> = bounds.iter().map(|(t, id)| format!("{t}:{id}")).collect();
    format!("{{{}}}", inner.join(","))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tally(rows: &[(&str, &str, i64)]) -> Tally {
        let mut t = Tally::new();
        for (thread, counter, n) in rows {
            t.entry((*thread).into()).or_default().insert((*counter).into(), *n);
        }
        t
    }

    #[test]
    fn matching_tallies_report_nothing() {
        let a = tally(&[("main", "x", 5), ("main", "y", 2)]);
        let r = compare(&a, &a.clone());
        assert_eq!((r.threads_checked, r.threads_drifted, r.missing, r.extra), (1, 0, 0, 0));
        assert!(r.drifts.is_empty());
    }

    #[test]
    fn dropped_and_double_counted_posts_are_both_found() {
        let mirror = tally(&[("main", "x", 5), ("main", "y", 2), ("side", "z", 1)]);
        let stats = tally(&[("main", "x", 4), ("main", "y", 3)]);
        let r = compare(&mirror, &stats);
        assert_eq!((r.threads_checked, r.threads_drifted, r.missing, r.extra), (2, 2, 2, 1));
        assert_eq!(r.drifts.len(), 3);
    }

    #[test]
    fn bounds_are_a_clickhouse_map() {
        assert_eq!(bounds_param(&[(1, 50), (7, 9)]), "{1:50,7:9}");
        assert_eq!(bounds_param(&[]), "{}");
    }
}
