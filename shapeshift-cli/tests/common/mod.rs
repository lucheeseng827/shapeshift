//! What the CLI's live tests share.

/// Drops its replication slot however the test ends: one left behind would keep WAL on the
/// test server for good. Its own connection, and no panic, as it may run while one unwinds.
pub struct SlotGuard(pub postgres::Config, pub String);

impl Drop for SlotGuard {
    fn drop(&mut self) {
        if let Ok(mut db) = self.0.connect(postgres::NoTls) {
            let _ = db.execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
                 WHERE slot_name = $1",
                &[&self.1],
            );
        }
    }
}
