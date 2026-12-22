//! What a capture's replication slot, as a sync step reports it (`sync.slot`, SPEC §5c), says is
//! wrong: one reading, and one wording, for `shapeshift sync slot` and for whatever watches the
//! steps' reports.

use serde_json::Value;

use crate::size::human_bytes;

/// How bad a slot's finding is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotSeverity {
    /// The capture cannot resume, or soon will not: the table may need a resync.
    Critical,
    /// Worth a look: the slot keeps more than it was meant to, or is not watched.
    Warning,
}

/// What is wrong with a slot, from its report (`sync.slot` as a step writes it), if anything:
/// - critical: not on a primary (a capture yet to make it, or a slot dropped, or a failover to a
///   server without it), `lost`, or `unreserved` (past the server's `max_slot_wal_keep_size`);
/// - a warning: not on a seed server that is a standby (its slots are its own, so the
///   capture's goes unwatched), or keeping more WAL than `threshold`, given as its bytes and the
///   name it is set by (`--max-retained`).
pub fn slot_finding(
    slot: &Value,
    threshold: Option<(u64, &str)>,
) -> Option<(SlotSeverity, String)> {
    let name = slot["name"].as_str().unwrap_or("?");
    let idle = || {
        if slot["active"] == false {
            " (no reader is attached: has the capture stopped?)"
        } else {
            ""
        }
    };
    if slot["found"] == false {
        return Some(if slot["standby"] == true {
            (
                SlotSeverity::Warning,
                format!(
                    "no slot `{name}` on the seed's server, a standby whose slots are its own: the \
                     capture's is on the primary (before Postgres 17 a standby carries none of \
                     them), and is not watched"
                ),
            )
        } else {
            (
                SlotSeverity::Critical,
                format!(
                    "no slot `{name}` on the seed's server. A capture yet to make it must start \
                     before the seed; a slot dropped, or a failover to a server without it, leaves \
                     the changes since out of the feed, and the table needs a resync"
                ),
            )
        });
    }
    match slot["wal_status"].as_str() {
        Some("lost") => {
            return Some((
                SlotSeverity::Critical,
                format!(
                    "slot `{name}` is lost: the server removed WAL it still needed (past \
                     `max_slot_wal_keep_size`), so the capture cannot resume, and the table needs \
                     a resync"
                ),
            ))
        }
        Some("unreserved") => {
            return Some((
                SlotSeverity::Critical,
                format!(
                    "slot `{name}` keeps more WAL than the server's `max_slot_wal_keep_size`: the \
                     WAL its capture needs may go at the next checkpoint{}",
                    idle()
                ),
            ))
        }
        _ => {}
    }
    let kept = slot["retained_bytes"].as_u64()?;
    let (max, by) = threshold.filter(|(max, _)| kept > *max)?;
    Some((
        SlotSeverity::Warning,
        format!(
            "slot `{name}` keeps {} of WAL on the seed's server, past {by} {}{}{}",
            human_bytes(kept),
            human_bytes(max),
            match slot["safe_wal_size_bytes"].as_i64() {
                Some(n) if n > 0 => format!(", {} more before it is lost", human_bytes(n as u64)),
                _ => String::new(),
            },
            idle()
        ),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn slot(status: &str, kept: Option<u64>, active: bool) -> Value {
        json!({ "name": "debezium", "found": true, "standby": false, "type": "logical",
                "active": active, "wal_status": status, "retained_bytes": kept,
                "safe_wal_size_bytes": 5i64 << 30 })
    }

    #[test]
    fn a_slot_gone_lost_or_past_its_cap_is_critical_and_one_past_its_threshold_a_warning() {
        let mib = 1u64 << 20;
        let at = Some((10 * mib, "--max-retained"));
        assert_eq!(
            slot_finding(&slot("reserved", Some(5 * mib), true), at),
            None
        );
        // `extended`: past `wal_keep_size`, still kept: nothing of its own.
        assert_eq!(
            slot_finding(&slot("extended", Some(5 * mib), true), at),
            None
        );
        assert_eq!(
            slot_finding(&slot("reserved", Some(50 * mib), true), None),
            None
        );
        let (sev, m) = slot_finding(&slot("reserved", Some(12 * mib), false), at).unwrap();
        assert_eq!(sev, SlotSeverity::Warning);
        assert!(
            m.contains("keeps 12.0 MiB of WAL on the seed's server, past --max-retained 10.0 MiB")
                && m.contains("5.0 GiB more before it is lost")
                && m.contains("has the capture stopped?"),
            "{m}"
        );
        let (sev, m) = slot_finding(&slot("unreserved", Some(90 * mib), true), None).unwrap();
        assert_eq!(sev, SlotSeverity::Critical);
        assert!(
            m.contains("max_slot_wal_keep_size") && !m.contains("stopped"),
            "{m}"
        );
        let (sev, m) = slot_finding(&slot("lost", None, false), None).unwrap();
        assert_eq!(sev, SlotSeverity::Critical);
        assert!(m.contains("is lost") && m.contains("resync"), "{m}");
        let gone = json!({ "name": "debezium", "found": false, "standby": false });
        let (sev, m) = slot_finding(&gone, None).unwrap();
        assert_eq!(sev, SlotSeverity::Critical);
        assert!(
            m.contains("must start before the seed") && m.contains("resync"),
            "{m}"
        );
        let standby = json!({ "name": "debezium", "found": false, "standby": true });
        let (sev, m) = slot_finding(&standby, None).unwrap();
        assert_eq!(sev, SlotSeverity::Warning);
        assert!(m.contains("on the primary") && !m.contains("resync"), "{m}");
    }
}
