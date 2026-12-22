//! Command key extraction used for routing and ACL checks.
use super::*;
use rr_kernel::integer;

impl Op {
    /// Fast single-key classification for common commands. Returns None when the
    /// command uses no key, multiple keys, or special key position rules.
    pub fn single_key(&self) -> Option<&[u8]> {
        match self.name.as_str() {
            // LMPOP with one key stays on the single-shard path.
            "LMPOP" | "ZMPOP" if self.args.first().and_then(|n| integer(n)) == Some(1) => {
                self.args.get(1).map(Vec::as_slice)
            }
            "PING"
            | "ECHO"
            | "TIME"
            | "PUBLISH"
            | "KEYS"
            | "SCAN"
            | "RANDOMKEY"
            | "SWAPDB"
            | "DBSIZE"
            | "FLUSHDB"
            | "FLUSHALL"
            | "MSET"
            | "MSETNX"
            | "MSETEX"
            | "MGET"
            | "DEL"
            | "UNLINK"
            | "EXISTS"
            | "TOUCH"
            | "RENAME"
            | "RENAMENX"
            | "SMOVE"
            | "LMOVE"
            | "RPOPLPUSH"
            | "LMPOP"
            | "ZMPOP"
            | "LCS"
            | "ZRANGESTORE"
            | "SDIFF"
            | "SINTER"
            | "SUNION"
            | "SDIFFSTORE"
            | "SINTERSTORE"
            | "SUNIONSTORE"
            | "SINTERCARD"
            | "SUNIONCARD"
            | "SDIFFCARD"
            | "ZUNION"
            | "ZINTER"
            | "ZDIFF"
            | "ZINTERCARD"
            | "ZUNIONSTORE"
            | "ZINTERSTORE"
            | "ZDIFFSTORE"
            | "BITOP"
            | "PFCOUNT"
            | "PFMERGE"
            | "COPY"
            | "MOVE"
            | "SORT"
            | "SORT_RO"
            | "EVAL"
            | "EVAL_RO"
            | "EVALSHA"
            | "EVALSHA_RO"
            | "FCALL"
            | "FCALL_RO"
            | "XREAD"
            | "XREADGROUP"
            | "GEOSEARCHSTORE"
            | "GEOSEARCH"
            | "GEORADIUS"
            | "GEORADIUSBYMEMBER"
            | "GEORADIUS_RO"
            | "GEORADIUSBYMEMBER_RO"
            | "BLPOP"
            | "BRPOP"
            | "BLMOVE"
            | "LMOVEM"
            | "BLMOVEM"
            | "ZMOVE"
            | "BZMOVE"
            | "ZMOVEMEMBER"
            | "BRPOPLPUSH"
            | "BLMPOP"
            | "BZPOPMIN"
            | "BZPOPMAX"
            | "BZMPOP" => None,
            "OBJECT" | "MEMORY" | "XGROUP" | "XINFO" => self.args.get(1).map(Vec::as_slice),
            _ => self.args.first().map(Vec::as_slice),
        }
    }
}
impl Op {
    pub fn keys(&self) -> Option<Vec<&[u8]>> {
        let a: Vec<&[u8]> = self.args.iter().map(Vec::as_slice).collect();
        let name = self.name.as_str();
        if matches!(
            name,
            "SELECT"
                | "UNWATCH"
                | "FLUSHALL"
                | "FLUSHDB"
                | "EVAL"
                | "EVAL_RO"
                | "EVALSHA"
                | "EVALSHA_RO"
                | "MOVE"
                | "COPY"
                | "KEYS"
                | "SWAPDB"
                | "DBSIZE"
                | "RANDOMKEY"
                | "SCAN"
                | "SORT"
                | "SORT_RO"
                | "DUMP"
                | "GEOPOS"
                | "GEOHASH"
                | "GEODIST"
                | "GEOSEARCH"
                | "GEORADIUS_RO"
                | "GEORADIUSBYMEMBER_RO"
                | "PFCOUNT"
                | "RESTORE"
                | "OBJECT"
                | "MEMORY"
                | "BITOP"
                | "XREAD"
                | "XREADGROUP"
                | "XGROUP"
                | "XINFO"
        ) {
            return None;
        }
        if a.is_empty() {
            return list(vec![]);
        }
        match name {
            "FCALL" | "FCALL_RO" => {
                let n = integer(&self.args[1])
                    .and_then(|x| usize::try_from(x).ok())
                    .unwrap_or(0);
                if n == 0 || 2 + n > a.len() {
                    list(vec![])
                } else {
                    list(a[2..2 + n].to_vec())
                }
            }
            "PING" | "ECHO" | "TIME" | "PUBLISH" => list(vec![]),
            "SELECT"
            | "UNWATCH"
            | "FLUSHALL"
            | "FLUSHDB"
            | "EVAL"
            | "EVALSHA"
            | "MOVE"
            | "COPY"
            | "KEYS"
            | "SWAPDB"
            | "SORT"
            | "SORT_RO"
            | "DUMP"
            | "RESTORE"
            | "OBJECT"
            | "MEMORY"
            | "BITOP"
            | "XREAD"
            | "XREADGROUP"
            | "XGROUP"
            | "XINFO"
            | "GEOSEARCH"
            | "GEORADIUS"
            | "GEORADIUSBYMEMBER"
            | "GEORADIUS_RO"
            | "GEORADIUSBYMEMBER_RO" => None,
            "MSETEX" => {
                let n = integer(&self.args[0])
                    .and_then(|v| usize::try_from(v).ok())
                    .filter(|n| *n <= (a.len() - 1) / 2)
                    .unwrap_or(0);
                list(a[1..].iter().step_by(2).take(n).copied().collect())
            }
            "MSET" | "MSETNX" => Some(a.into_iter().step_by(2).collect()),
            "DEL" | "UNLINK" | "EXISTS" | "TOUCH" | "MGET" | "PFCOUNT" | "PFMERGE" => list(a),
            "GEOSEARCHSTORE" | "RENAME" | "RENAMENX" | "LCS" | "SMOVE" | "LMOVE" | "RPOPLPUSH"
            | "ZRANGESTORE" => list(vec![a[0], a[1]]),
            "SDIFF" | "SINTER" | "SUNION" | "SDIFFSTORE" | "SINTERSTORE" | "SUNIONSTORE" => list(a),
            "SINTERCARD" | "SUNIONCARD" | "SDIFFCARD" | "ZUNION" | "ZINTER" | "ZDIFF"
            | "ZINTERCARD" => {
                let n = integer(&self.args[0])
                    .and_then(|x| usize::try_from(x).ok())
                    .unwrap_or(0);
                if n == 0 || 1 + n > a.len() {
                    list(vec![])
                } else {
                    list(a[1..1 + n].to_vec())
                }
            }
            "ZUNIONSTORE" | "ZINTERSTORE" | "ZDIFFSTORE" => {
                let n = integer(&self.args[1])
                    .and_then(|x| usize::try_from(x).ok())
                    .unwrap_or(0);
                if n == 0 || 2 + n > a.len() {
                    list(vec![a[0]])
                } else {
                    let mut v = vec![a[0]];
                    v.extend_from_slice(&a[2..2 + n]);
                    list(v)
                }
            }
            "LMPOP" | "ZMPOP" => {
                let n = integer(&self.args[0])
                    .and_then(|x| usize::try_from(x).ok())
                    .unwrap_or(0);
                if n == 0 || 1 + n > a.len() {
                    list(vec![])
                } else {
                    list(a[1..1 + n].to_vec())
                }
            }
            "BLPOP" | "BRPOP" | "BZPOPMIN" | "BZPOPMAX" => {
                list(a[..a.len().saturating_sub(1)].to_vec())
            }
            "BLMOVE" | "BRPOPLPUSH" | "LMOVEM" | "BLMOVEM" | "ZMOVE" | "BZMOVE" | "ZMOVEMEMBER" => {
                list(a[..2.min(a.len())].to_vec())
            }
            "BLMPOP" | "BZMPOP" => {
                let n = integer(&self.args[1])
                    .and_then(|x| usize::try_from(x).ok())
                    .unwrap_or(0);
                if n == 0 || 2 + n > a.len() {
                    list(vec![])
                } else {
                    list(a[2..2 + n].to_vec())
                }
            }
            _ => list(vec![a[0]]),
        }
    }
}
