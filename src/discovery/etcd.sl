// etcd v3 HTTP/JSON gRPC-gateway client: KV (put, get, get_prefix, delete,
// CAS txn), leases (grant, keepalive, revoke), watches, and service discovery
// (lease-backed JSON registration + prefix discovery).

import "encoding";
import "httpc";
import "json";
import "strings";

pub gc struct EtcdConfig {
    endpoints: [str],
    username: str,
    password: str,
    token: str,
    ca_path: str,
}

pub gc struct EtcdClient {
    config: EtcdConfig,
    http: httpc.Client,
    lock: mutex,
    token: str,
    next_node: int,
}

pub gc struct EtcdLease {
    id: str,
    ttl: int,
}

pub gc struct EtcdWatchResult {
    revision: int,
    events: [WatchEvent],
}

pub fn etcd_default_config(endpoint: str) -> EtcdConfig {
    return EtcdConfig {
        endpoints: [endpoint],
        username: "",
        password: "",
        token: "",
        ca_path: "",
    };
}

pub fn etcd_new_client(cfg: EtcdConfig) -> result[EtcdClient, str] {
    if len(cfg.endpoints) == 0 {
        return err("etcd: at least one endpoint is required");
    }
    let clean: [str] = [];
    for ep in cfg.endpoints {
        guard let norm = normalize_endpoint(ep) else |e| { return err("etcd: " + e); }
        push(clean, norm);
    }
    if has_crlf(cfg.username) || has_crlf(cfg.password) || has_crlf(cfg.token) {
        return err("etcd: credentials cannot contain CR or LF");
    }
    let out_cfg = EtcdConfig {
        endpoints: clean,
        username: cfg.username,
        password: cfg.password,
        token: cfg.token,
        ca_path: cfg.ca_path,
    };
    return ok(EtcdClient {
        config: out_cfg,
        http: httpc.new_client(),
        lock: make_mutex(),
        token: cfg.token,
        next_node: 0,
    });
}

pub fn etcd_connect(endpoints_csv: str) -> result[EtcdClient, str] {
    let eps: [str] = [];
    for part in strings.split(endpoints_csv, ",") {
        let p = strings.trim(part);
        if len(p) > 0 { push(eps, p); }
    }
    if len(eps) == 0 {
        return err("etcd: endpoints cannot be empty");
    }
    let cfg = etcd_default_config(eps[0]);
    cfg.endpoints = eps;
    return etcd_new_client(cfg);
}

pub fn etcd_from_env(getenv: fn(str) -> opt[str]) -> result[EtcdClient, str] {
    let eps = getenv("ETCD_ENDPOINTS") ?? "http://127.0.0.1:2379";
    guard let c = etcd_connect(eps) else |e| { return err(e); }
    c.config.username = getenv("ETCD_USER") ?? "";
    c.config.password = getenv("ETCD_PASSWORD") ?? "";
    c.config.ca_path = getenv("ETCD_CA_PATH") ?? "";
    let tok = getenv("ETCD_TOKEN") ?? "";
    if len(tok) > 0 {
        c.token = tok;
    }
    return ok(c);
}

pub fn etcd_close(c: EtcdClient) {
    httpc.close_idle(c.http);
}

fn etcd_next_index(c: EtcdClient) -> int {
    mutex_lock(c.lock);
    defer mutex_unlock(c.lock);
    let idx = c.next_node % len(c.config.endpoints);
    c.next_node = (idx + 1) % len(c.config.endpoints);
    return idx;
}

fn etcd_get_token(c: EtcdClient) -> str {
    mutex_lock(c.lock);
    defer mutex_unlock(c.lock);
    return c.token;
}

fn etcd_set_token(c: EtcdClient, tok: str) {
    mutex_lock(c.lock);
    defer mutex_unlock(c.lock);
    c.token = tok;
}

gc struct WireEtcdError {
    error: opt[str],
    message: opt[str],
    code: opt[int],
}

fn etcd_format_error(status: int, body: str) -> str {
    let r: result[WireEtcdError, str] = json.decode(strings.trim(body));
    if let w = r {
        let msg = w.message ?? (w.error ?? "");
        if len(msg) > 0 {
            return "etcd: HTTP " + to_str(status) + ": " + msg;
        }
    }
    return "etcd: HTTP " + to_str(status) + ": " + strings.trim(body);
}

fn etcd_post(c: EtcdClient, path: str, body_json: str, retry_failover: bool, deadline: until) -> result[str, str] {
    let n = len(c.config.endpoints);
    let start = etcd_next_index(c);
    let attempts = 1;
    if retry_failover && n > 1 {
        attempts = n;
    }
    let tok = etcd_get_token(c);
    let last_err = "";
    for i in 0..attempts {
        let ep = c.config.endpoints[(start + i) % n];
        let req = httpc.new_request("POST", ep + path);
        req.body = to_bytes(body_json);
        req.max_redirects = 0;
        req.headers["Content-Type"] = "application/json";
        req.headers["Accept"] = "application/json";
        if len(c.config.ca_path) > 0 {
            req.ca_path = c.config.ca_path;
        }
        if len(tok) > 0 {
            req.headers["Authorization"] = tok;
        }
        let rr = httpc.client_send(c.http, req, deadline);
        if let resp = rr {
            let text = to_str(resp.body);
            if resp.status >= 200 && resp.status < 300 {
                return ok(text);
            }
            return err(etcd_format_error(resp.status, text));
        } else |e| {
            last_err = e;
        }
    }
    return err("etcd: request failed: " + last_err);
}

// Authenticate with username/password and store the returned token.
gc struct WireAuthResp {
    token: opt[str],
}

pub fn etcd_authenticate(c: EtcdClient, username: str, password: str, deadline: until) -> result[str, str] {
    let body = "{\"name\":" + json.encode(username) + ",\"password\":" + json.encode(password) + "}";
    guard let text = etcd_post(c, "/v3/auth/authenticate", body, true, deadline) else |e| { return err(e); }
    let r: result[WireAuthResp, str] = json.decode(text);
    guard let w = r else |e| { return err("etcd: decode auth response: " + e); }
    let tok = w.token ?? "";
    if len(tok) == 0 {
        return err("etcd: authenticate returned empty token");
    }
    etcd_set_token(c, tok);
    return ok(tok);
}

// --- Wire shapes ---

gc struct WireEtcdHeader {
    revision: opt[str],
}

gc struct WireEtcdKV {
    key: opt[str],
    value: opt[str],
    create_revision: opt[str],
    mod_revision: opt[str],
    version: opt[str],
    lease: opt[str],
}

gc struct WireEtcdPutResp {
    header: opt[WireEtcdHeader],
}

gc struct WireEtcdRangeResp {
    header: opt[WireEtcdHeader],
    kvs: opt[[WireEtcdKV]],
}

gc struct WireEtcdDeleteResp {
    deleted: opt[str],
}

gc struct WireEtcdTxnResp {
    succeeded: opt[bool],
}

gc struct WireEtcdLeaseGrant {
    id: opt[str] `json:"ID"`,
    ttl: opt[str] `json:"TTL"`,
}

gc struct WireEtcdKeepAliveInner {
    ttl: opt[str] `json:"TTL"`,
}

gc struct WireEtcdKeepAlive {
    res: opt[WireEtcdKeepAliveInner] `json:"result"`,
}

gc struct WireEtcdEvent {
    ev_type: opt[str] `json:"type"`,
    kv: opt[WireEtcdKV],
}

gc struct WireEtcdWatchInner {
    header: opt[WireEtcdHeader],
    events: opt[[WireEtcdEvent]],
}

gc struct WireEtcdWatchChunk {
    res: opt[WireEtcdWatchInner] `json:"result"`,
}

fn opt_str_int(v: opt[str]) -> int {
    guard let s = v else { return 0; }
    return to_int(strings.trim(s)) ?? 0;
}

fn decode_etcd_kv(w: WireEtcdKV) -> result[KV, str] {
    guard let kb = encoding.base64_decode(w.key ?? "") else |e| {
        return err("etcd: decode key base64: " + e);
    }
    let vb = b"";
    if let vraw = w.value {
        if len(vraw) > 0 {
            guard let dec = encoding.base64_decode(vraw) else |e| {
                return err("etcd: decode value base64: " + e);
            }
            vb = dec;
        }
    }
    return ok(KV {
        key: to_str(kb),
        value: vb,
        create_revision: opt_str_int(w.create_revision),
        mod_revision: opt_str_int(w.mod_revision),
        version: opt_str_int(w.version),
        lease_or_session: w.lease ?? "",
    });
}

// --- KV operations ---

pub fn etcd_put(c: EtcdClient, key: str, value: bytes, lease_id: str, deadline: until) -> result[int, str] {
    let k64 = encoding.base64_encode(to_bytes(key));
    let v64 = encoding.base64_encode(value);
    let body = "{\"key\":" + json.encode(k64) + ",\"value\":" + json.encode(v64);
    if len(lease_id) > 0 && lease_id != "0" {
        body = body + ",\"lease\":" + json.encode(lease_id);
    }
    body = body + "}";
    guard let text = etcd_post(c, "/v3/kv/put", body, false, deadline) else |e| { return err(e); }
    let r: result[WireEtcdPutResp, str] = json.decode(text);
    guard let w = r else |e| { return err("etcd: decode put response: " + e); }
    if let h = w.header {
        return ok(opt_str_int(h.revision));
    }
    return ok(0);
}

pub fn etcd_get(c: EtcdClient, key: str, deadline: until) -> result[opt[KV], str] {
    let k64 = encoding.base64_encode(to_bytes(key));
    let body = "{\"key\":" + json.encode(k64) + "}";
    guard let text = etcd_post(c, "/v3/kv/range", body, true, deadline) else |e| { return err(e); }
    let r: result[WireEtcdRangeResp, str] = json.decode(text);
    guard let w = r else |e| { return err("etcd: decode range response: " + e); }
    if let kvs = w.kvs {
        if len(kvs) > 0 {
            guard let item = decode_etcd_kv(kvs[0]) else |e| { return err(e); }
            return ok(some(item));
        }
    }
    let no_kv: opt[KV] = none;
    return ok(no_kv);
}

pub fn etcd_get_prefix(c: EtcdClient, prefix: str, deadline: until) -> result[[KV], str] {
    let kb = to_bytes(prefix);
    let end_b = prefix_range_end(kb);
    let body = "{\"key\":" + json.encode(encoding.base64_encode(kb)) +
        ",\"range_end\":" + json.encode(encoding.base64_encode(end_b)) + "}";
    guard let text = etcd_post(c, "/v3/kv/range", body, true, deadline) else |e| { return err(e); }
    let r: result[WireEtcdRangeResp, str] = json.decode(text);
    guard let w = r else |e| { return err("etcd: decode range response: " + e); }
    let out: [KV] = [];
    if let kvs = w.kvs {
        for item in kvs {
            guard let kv = decode_etcd_kv(item) else |e| { return err(e); }
            push(out, kv);
        }
    }
    return ok(out);
}

pub fn etcd_delete(c: EtcdClient, key: str, deadline: until) -> result[int, str] {
    let k64 = encoding.base64_encode(to_bytes(key));
    let body = "{\"key\":" + json.encode(k64) + "}";
    guard let text = etcd_post(c, "/v3/kv/deleterange", body, false, deadline) else |e| { return err(e); }
    let r: result[WireEtcdDeleteResp, str] = json.decode(text);
    guard let w = r else |e| { return err("etcd: decode delete response: " + e); }
    return ok(opt_str_int(w.deleted));
}

pub fn etcd_delete_prefix(c: EtcdClient, prefix: str, deadline: until) -> result[int, str] {
    let kb = to_bytes(prefix);
    let end_b = prefix_range_end(kb);
    let body = "{\"key\":" + json.encode(encoding.base64_encode(kb)) +
        ",\"range_end\":" + json.encode(encoding.base64_encode(end_b)) + "}";
    guard let text = etcd_post(c, "/v3/kv/deleterange", body, false, deadline) else |e| { return err(e); }
    let r: result[WireEtcdDeleteResp, str] = json.decode(text);
    guard let w = r else |e| { return err("etcd: decode delete response: " + e); }
    return ok(opt_str_int(w.deleted));
}

// Compare-and-swap on mod_revision (pass expected_mod_rev == 0 to create only if absent).
pub fn etcd_cas(
    c: EtcdClient,
    key: str,
    expected_mod_rev: int,
    new_value: bytes,
    lease_id: str,
    deadline: until,
) -> result[bool, str] {
    let k64 = encoding.base64_encode(to_bytes(key));
    let v64 = encoding.base64_encode(new_value);
    let put_req = "{\"key\":" + json.encode(k64) + ",\"value\":" + json.encode(v64);
    if len(lease_id) > 0 && lease_id != "0" {
        put_req = put_req + ",\"lease\":" + json.encode(lease_id);
    }
    put_req = put_req + "}";
    let body = "{\"compare\":[{\"key\":" + json.encode(k64) +
        ",\"result\":\"EQUAL\",\"target\":\"MOD\",\"mod_revision\":" + to_str(expected_mod_rev) +
        "}],\"success\":[{\"request_put\":" + put_req + "}]}";
    guard let text = etcd_post(c, "/v3/kv/txn", body, false, deadline) else |e| { return err(e); }
    let r: result[WireEtcdTxnResp, str] = json.decode(text);
    guard let w = r else |e| { return err("etcd: decode txn response: " + e); }
    return ok(w.succeeded ?? false);
}

// --- Leases ---

pub fn etcd_lease_grant(c: EtcdClient, ttl_seconds: int, deadline: until) -> result[EtcdLease, str] {
    let body = "{\"TTL\":" + to_str(ttl_seconds) + "}";
    guard let text = etcd_post(c, "/v3/lease/grant", body, false, deadline) else |e| { return err(e); }
    let r: result[WireEtcdLeaseGrant, str] = json.decode(text);
    guard let w = r else |e| { return err("etcd: decode lease grant: " + e); }
    return ok(EtcdLease { id: w.id ?? "", ttl: opt_str_int(w.ttl) });
}

pub fn etcd_lease_keepalive(c: EtcdClient, lease_id: str, deadline: until) -> result[int, str] {
    let body = "{\"ID\":" + json.encode(lease_id) + "}";
    guard let text = etcd_post(c, "/v3/lease/keepalive", body, false, deadline) else |e| { return err(e); }
    let r: result[WireEtcdKeepAlive, str] = json.decode(text);
    guard let w = r else |e| { return err("etcd: decode lease keepalive: " + e); }
    if let inner = w.res {
        return ok(opt_str_int(inner.ttl));
    }
    return ok(0);
}

pub fn etcd_lease_revoke(c: EtcdClient, lease_id: str, deadline: until) -> result[bool, str] {
    let body = "{\"ID\":" + json.encode(lease_id) + "}";
    guard let _text = etcd_post(c, "/v3/lease/revoke", body, false, deadline) else |e| { return err(e); }
    return ok(true);
}

// --- Watch (gRPC-gateway NDJSON watch response) ---

pub fn etcd_watch_prefix(
    c: EtcdClient,
    prefix: str,
    start_revision: int,
    deadline: until,
) -> result[EtcdWatchResult, str] {
    let kb = to_bytes(prefix);
    let end_b = prefix_range_end(kb);
    let body = "{\"create_request\":{\"key\":" + json.encode(encoding.base64_encode(kb)) +
        ",\"range_end\":" + json.encode(encoding.base64_encode(end_b));
    if start_revision > 0 {
        body = body + ",\"start_revision\":" + to_str(start_revision);
    }
    body = body + "}}";
    guard let text = etcd_post(c, "/v3/watch", body, true, deadline) else |e| { return err(e); }
    let rev = start_revision;
    let events: [WatchEvent] = [];
    for raw_line in strings.split(text, "\n") {
        let line = strings.trim(raw_line);
        if len(line) == 0 { continue; }
        let cr: result[WireEtcdWatchChunk, str] = json.decode(line);
        guard let chunk = cr else |e| { return err("etcd: decode watch chunk: " + e); }
        if let inner = chunk.res {
            if let h = inner.header {
                let hr = opt_str_int(h.revision);
                if hr > rev { rev = hr; }
            }
            if let evs = inner.events {
                for ev in evs {
                    if let wkv = ev.kv {
                        guard let kv = decode_etcd_kv(wkv) else |e| { return err(e); }
                        let kind = EventKind.Put;
                        if (ev.ev_type ?? "") == "DELETE" {
                            kind = EventKind.Delete;
                        }
                        push(events, WatchEvent { kind: kind, kv: kv });
                    }
                }
            }
        }
    }
    return ok(EtcdWatchResult { revision: rev, events: events });
}

// --- Service discovery over etcd (lease-backed JSON instances under `<prefix>/<name>/<id>`) ---

pub fn etcd_register_service(
    c: EtcdClient,
    prefix: str,
    inst: ServiceInstance,
    lease_id: str,
    deadline: until,
) -> result[int, str] {
    let base = strings.trim(prefix);
    while strings.has_suffix(base, "/") {
        base = strings.slice(base, 0, len(base) - 1);
    }
    let key = base + "/" + inst.name + "/" + inst.id;
    return etcd_put(c, key, to_bytes(json.encode(inst)), lease_id, deadline);
}

pub fn etcd_discover(
    c: EtcdClient,
    prefix: str,
    service_name: str,
    deadline: until,
) -> result[[ServiceInstance], str] {
    let base = strings.trim(prefix);
    while strings.has_suffix(base, "/") {
        base = strings.slice(base, 0, len(base) - 1);
    }
    guard let kvs = etcd_get_prefix(c, base + "/" + service_name + "/", deadline) else |e| { return err(e); }
    let out: [ServiceInstance] = [];
    for kv in kvs {
        let r: result[ServiceInstance, str] = json.decode(to_str(kv.value));
        guard let inst = r else |e| { return err("etcd: decode service instance " + kv.key + ": " + e); }
        push(out, inst);
    }
    return ok(out);
}
