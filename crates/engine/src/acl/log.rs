//! Bounded ACL security log with Redis-compatible entries.
use rr_kernel::Reply;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone)]
pub(crate) struct Entry {
    pub count: u64,
    pub reason: String,
    pub context: String,
    pub object: Vec<u8>,
    pub username: String,
    pub client_info: String,
    pub entry_id: u64,
    pub created: u64,
    pub updated: u64,
}

fn millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Default)]
pub(crate) struct Log {
    entries: Vec<Entry>,
    next_id: u64,
}

const MAX_ENTRIES: usize = 128;

impl Log {
    pub(crate) fn record(
        &mut self,
        username: &str,
        reason: &str,
        context: &str,
        object: &[u8],
        client_info: &str,
    ) {
        let now = millis();
        if let Some(pos) = self.entries.iter().position(|e| {
            e.username == username
                && e.reason == reason
                && e.context == context
                && e.object == object
                && now.abs_diff(e.updated) <= 60_000
        }) {
            let mut e = self.entries.remove(pos);
            e.count += 1;
            e.updated = now;
            e.client_info = client_info.to_string();
            self.entries.insert(0, e);
            return;
        }
        let id = self.next_id;
        self.next_id += 1;
        self.entries.insert(
            0,
            Entry {
                count: 1,
                reason: reason.to_string(),
                context: context.to_string(),
                object: object.to_vec(),
                username: username.to_string(),
                client_info: client_info.to_string(),
                entry_id: id,
                created: now,
                updated: now,
            },
        );
        if self.entries.len() > MAX_ENTRIES {
            self.entries.truncate(MAX_ENTRIES);
        }
    }
    pub(crate) fn reset(&mut self) {
        self.entries.clear();
    }
    fn age(&self, e: &Entry) -> String {
        let now = millis();
        let age = now.saturating_sub(e.created) as f64 / 1000.0;
        if age == 0.0 {
            "0".into()
        } else {
            let s = format!("{age:.3}");
            s.trim_end_matches('0').trim_end_matches('.').to_string()
        }
    }
    pub(crate) fn reply(&self, count: Option<usize>) -> Reply {
        let mut list: Vec<&Entry> = self.entries.iter().collect();
        if let Some(n) = count {
            list.truncate(n);
        }
        Reply::Array(
            list.into_iter()
                .map(|e| {
                    Reply::Map(vec![
                        Reply::bulk("count"),
                        Reply::Int(e.count as i64),
                        Reply::bulk("reason"),
                        Reply::Bulk(e.reason.as_bytes().to_vec()),
                        Reply::bulk("context"),
                        Reply::Bulk(e.context.as_bytes().to_vec()),
                        Reply::bulk("object"),
                        Reply::Bulk(e.object.clone()),
                        Reply::bulk("username"),
                        Reply::Bulk(e.username.as_bytes().to_vec()),
                        Reply::bulk("age-seconds"),
                        Reply::Bulk(self.age(e).into_bytes()),
                        Reply::bulk("client-info"),
                        Reply::Bulk(e.client_info.as_bytes().to_vec()),
                        Reply::bulk("entry-id"),
                        Reply::Int(e.entry_id as i64),
                        Reply::bulk("timestamp-created"),
                        Reply::Int(e.created as i64),
                        Reply::bulk("timestamp-last-updated"),
                        Reply::Int(e.updated as i64),
                    ])
                })
                .collect(),
        )
    }
}
