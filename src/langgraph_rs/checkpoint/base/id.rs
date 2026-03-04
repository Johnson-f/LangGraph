use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

static LAST_MILLIS: AtomicU64 = AtomicU64::new(0);
static ID_SEQUENCE: AtomicU64 = AtomicU64::new(0);

pub fn now_timestamp_string() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    format!("{}.{:09}Z", now.as_secs(), now.subsec_nanos())
}

pub fn next_checkpoint_id(clock_seq: i64) -> String {
    let millis = next_monotonic_millis();
    let seq = ID_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    format!("{millis:020}-{seq:010}-{clock_seq:+06}")
}

fn next_monotonic_millis() -> u64 {
    let now_millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;

    loop {
        let last = LAST_MILLIS.load(Ordering::Relaxed);
        let next = if now_millis > last {
            now_millis
        } else {
            last.saturating_add(1)
        };

        if LAST_MILLIS
            .compare_exchange(last, next, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            return next;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::next_checkpoint_id;

    #[test]
    fn checkpoint_ids_are_monotonic() {
        let a = next_checkpoint_id(0);
        let b = next_checkpoint_id(0);
        assert!(b > a);
    }
}
