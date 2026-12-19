//! Blocking WAIT and WAITAOF command handling for one client connection.
use super::*;
use rr_kernel::{Args, Reply};

impl Connection {
    pub(super) fn wait_reply(&self, a: &Args) -> Reply {
        let spec = match rr_commands::parse_wait_args(a, self.engine.is_replica()) {
            Ok(spec) => spec,
            Err(e) => return e,
        };
        let target = self.repl_woff;
        let acks = self.engine.replica_acks(target) as i64;
        if acks >= spec.numreplicas {
            return Reply::Int(acks);
        }
        self.engine.request_replica_ack();
        let timeout =
            (spec.timeout_ms > 0).then(|| std::time::Duration::from_millis(spec.timeout_ms));
        Reply::Int(
            self.engine
                .wait_replica_acks(target, spec.numreplicas as usize, timeout) as i64,
        )
    }
    pub(super) fn waitaof_reply(&self, a: &Args) -> Reply {
        let spec = match rr_commands::parse_waitaof_args(
            a,
            self.engine.is_replica(),
            self.engine.aof_enabled(),
        ) {
            Ok(spec) => spec,
            Err(e) => return e,
        };
        let repl_target = self.repl_woff;
        let aof_target = self.aof_woff;
        let deadline = (spec.timeout_ms > 0)
            .then(|| std::time::Instant::now() + std::time::Duration::from_millis(spec.timeout_ms));
        let mut requested_ack = false;
        loop {
            let local = self.engine.local_aof_synced(aof_target);
            let replicas = self.engine.aof_replica_acks(repl_target) as i64;
            if local as i64 >= spec.numlocal && replicas >= spec.numreplicas {
                return Reply::Array(vec![Reply::Int(local as i64), Reply::Int(replicas)]);
            }
            let remaining = match deadline {
                None => None,
                Some(deadline) => {
                    let now = std::time::Instant::now();
                    if now >= deadline {
                        return Reply::Array(vec![Reply::Int(local as i64), Reply::Int(replicas)]);
                    }
                    Some(deadline - now)
                }
            };
            if spec.numlocal > 0 && !local {
                let _ = self.engine.wait_local_aof(aof_target, remaining);
            } else {
                if !requested_ack {
                    self.engine.request_replica_ack();
                    requested_ack = true;
                }
                let _ = self.engine.wait_aof_replica_acks(
                    repl_target,
                    spec.numreplicas as usize,
                    remaining,
                );
            }
        }
    }
}
