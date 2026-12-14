// Shared data models for etcd v3 and Consul v1: key/value entries,
// watch events, and service discovery instances.

import "strings";

pub enum EventKind {
    Put,
    Delete,
}

pub gc struct KV {
    key: str,
    value: bytes,
    create_revision: int,
    mod_revision: int,
    version: int,
    lease_or_session: str,
}

pub gc struct WatchEvent {
    kind: EventKind,
    kv: KV,
}

pub gc struct ServiceInstance {
    id: str,
    name: str,
    address: str,
    port: int,
    tags: [str],
    meta: map[str]str,
    healthy: bool,
}

fn has_crlf(s: str) -> bool {
    for b in to_bytes(s) {
        if b == 10 || b == 13 {
            return true;
        }
    }
    return false;
}

fn normalize_endpoint(raw: str) -> result[str, str] {
    let u = strings.trim(raw);
    while strings.has_suffix(u, "/") {
        u = strings.slice(u, 0, len(u) - 1);
    }
    if len(u) == 0 {
        return err("discovery: endpoint cannot be empty");
    }
    if has_crlf(u) {
        return err("discovery: endpoint contains CR or LF");
    }
    if !strings.has_prefix(u, "http://") && !strings.has_prefix(u, "https://") {
        return err("discovery: endpoint must start with http:// or https://");
    }
    return ok(u);
}

// Compute the lexicographical prefix end key for etcd range/watch queries
// (increments the last byte < 0xFF, matching etcd's clientv3.GetPrefixRangeEnd).
pub fn prefix_range_end(prefix: bytes) -> bytes {
    if len(prefix) == 0 {
        return b"\x00";
    }
    let n = len(prefix);
    let i = n - 1;
    while i >= 0 {
        let b = prefix[i] as int;
        if b < 255 {
            let out = strings.bytes_zero(i + 1);
            for j in 0..i {
                out[j] = prefix[j];
            }
            out[i] = (b + 1) as u8;
            return out;
        }
        i -= 1;
    }
    return b"\x00";
}
