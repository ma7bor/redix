use rr_kernel::Reply;
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
};
pub trait PushSink: Send + Sync {
    fn push(&self, reply: Reply);
}
#[derive(Default)]
struct State {
    channels: HashMap<Vec<u8>, BTreeMap<u64, Arc<dyn PushSink>>>,
    patterns: BTreeMap<Vec<u8>, BTreeMap<u64, Arc<dyn PushSink>>>,
}
#[derive(Default)]
pub struct PubSub {
    state: Mutex<State>,
}
fn glob(pattern: &[u8], text: &[u8]) -> bool {
    fn go(p: &[u8], t: &[u8], pi: usize, ti: usize, depth: usize) -> bool {
        if depth > 128 {
            return false;
        }
        if pi == p.len() {
            return ti == t.len();
        }
        match p[pi] {
            b'*' => {
                let next = pi + 1;
                if next == p.len() {
                    return true;
                }
                for n in ti..=t.len() {
                    if go(p, t, next, n, depth + 1) {
                        return true;
                    }
                }
                false
            }
            b'?' => ti < t.len() && go(p, t, pi + 1, ti + 1, depth + 1),
            c => ti < t.len() && c == t[ti] && go(p, t, pi + 1, ti + 1, depth + 1),
        }
    }
    go(pattern, text, 0, 0, 0)
}
impl PubSub {
    pub fn subscribe(&self, client: u64, sink: &Arc<dyn PushSink>, channel: &[u8]) {
        self.state
            .lock()
            .unwrap()
            .channels
            .entry(channel.to_vec())
            .or_default()
            .insert(client, sink.clone());
    }
    pub fn unsubscribe(&self, client: u64, channel: &[u8]) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(m) = st.channels.get_mut(channel) {
            m.remove(&client);
            if m.is_empty() {
                st.channels.remove(channel);
            }
        }
    }
    pub fn psubscribe(&self, client: u64, sink: &Arc<dyn PushSink>, pattern: &[u8]) {
        self.state
            .lock()
            .unwrap()
            .patterns
            .entry(pattern.to_vec())
            .or_default()
            .insert(client, sink.clone());
    }
    pub fn punsubscribe(&self, client: u64, pattern: &[u8]) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(m) = st.patterns.get_mut(pattern) {
            m.remove(&client);
            if m.is_empty() {
                st.patterns.remove(pattern);
            }
        }
    }
    pub fn disconnect(&self, client: u64) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.channels.retain(|_, m| {
            m.remove(&client);
            !m.is_empty()
        });
        st.patterns.retain(|_, m| {
            m.remove(&client);
            !m.is_empty()
        });
    }
    pub fn publish(&self, channel: &[u8], message: &[u8]) -> i64 {
        self.deliver(channel, message, b"message")
    }
    pub fn publish_shard(&self, channel: &[u8], message: &[u8]) -> i64 {
        self.deliver(channel, message, b"smessage")
    }
    fn deliver(&self, channel: &[u8], message: &[u8], kind: &[u8]) -> i64 {
        let mut deliveries = vec![];
        let mut count = 0i64;
        {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(subs) = st.channels.get(channel) {
                for sink in subs.values() {
                    deliveries.push((
                        sink.clone(),
                        Reply::Push(vec![
                            Reply::Bulk(kind.to_vec()),
                            Reply::Bulk(channel.to_vec()),
                            Reply::Bulk(message.to_vec()),
                        ]),
                    ));
                    count += 1;
                }
            }
            for (pattern, subs) in &st.patterns {
                if glob(pattern, channel) {
                    for sink in subs.values() {
                        deliveries.push((
                            sink.clone(),
                            Reply::Push(vec![
                                Reply::Bulk(b"pmessage".to_vec()),
                                Reply::Bulk(pattern.clone()),
                                Reply::Bulk(channel.to_vec()),
                                Reply::Bulk(message.to_vec()),
                            ]),
                        ));
                        count += 1;
                    }
                }
            }
        }
        for (sink, reply) in deliveries {
            sink.push(reply);
        }
        count
    }
    pub fn channels(&self, pattern: Option<&[u8]>) -> Vec<Vec<u8>> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<Vec<u8>> = st
            .channels
            .keys()
            .filter(|c| pattern.is_none_or(|p| glob(p, c)))
            .cloned()
            .collect();
        out.sort();
        out
    }
    pub fn numsub(&self, channels: &[Vec<u8>]) -> Vec<(Vec<u8>, usize)> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        channels
            .iter()
            .map(|c| (c.clone(), st.channels.get(c).map_or(0, BTreeMap::len)))
            .collect()
    }
    pub fn numpat(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .patterns
            .len()
    }
}
