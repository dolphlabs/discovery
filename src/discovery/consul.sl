// Consul HTTP API v1 client: KV store, CAS, blocking-query watches,
// service registration/deregistration, health-filtered service discovery,
// and session-based distributed locks.

import "builder";
import "encoding";
import "httpc";
import "json";
import "sigv4";
import "strings";

pub gc struct ConsulConfig {
    endpoint: str,
    token: str,
    datacenter: str,
    namespace: str,
    ca_path: str,
}

pub gc struct ConsulClient {
    config: ConsulConfig,
    http: httpc.Client,
}

pub gc struct ConsulWatchResult {
    index: int,
    kvs: [KV],
}

pub gc struct ConsulServiceWatch {
    index: int,
    instances: [ServiceInstance],
}

pub fn consul_default_config(endpoint: str) -> ConsulConfig {
    return ConsulConfig {
        endpoint: endpoint,
        token: "",
        datacenter: "",
        namespace: "",
        ca_path: "",
    };
}

pub fn consul_new_client(cfg: ConsulConfig) -> result[ConsulClient, str] {
    guard let norm = normalize_endpoint(cfg.endpoint) else |e| { return err("consul: " + e); }
    if has_crlf(cfg.token) || has_crlf(cfg.datacenter) || has_crlf(cfg.namespace) {
        return err("consul: config fields cannot contain CR or LF");
    }
    let out_cfg = ConsulConfig {
        endpoint: norm,
        token: cfg.token,
        datacenter: cfg.datacenter,
        namespace: cfg.namespace,
        ca_path: cfg.ca_path,
    };
    return ok(ConsulClient {
        config: out_cfg,
        http: httpc.new_client(),
    });
}

pub fn consul_connect(endpoint: str) -> result[ConsulClient, str] {
    return consul_new_client(consul_default_config(endpoint));
}

pub fn consul_from_env(getenv: fn(str) -> opt[str]) -> result[ConsulClient, str] {
    let addr = getenv("CONSUL_HTTP_ADDR") ?? "http://127.0.0.1:8500";
    if !strings.has_prefix(addr, "http://") && !strings.has_prefix(addr, "https://") {
        let ssl = getenv("CONSUL_HTTP_SSL") ?? "";
        if ssl == "1" || ssl == "true" {
            addr = "https://" + addr;
        } else {
            addr = "http://" + addr;
        }
    }
    let cfg = consul_default_config(addr);
    cfg.token = getenv("CONSUL_HTTP_TOKEN") ?? "";
    cfg.datacenter = getenv("CONSUL_DATACENTER") ?? "";
    cfg.namespace = getenv("CONSUL_NAMESPACE") ?? "";
    cfg.ca_path = getenv("CONSUL_CACERT") ?? "";
    return consul_new_client(cfg);
}

pub fn consul_close(c: ConsulClient) {
    httpc.close_idle(c.http);
}

fn consul_encode_key(key: str) -> str {
    let k = key;
    while strings.has_prefix(k, "/") {
        k = strings.slice(k, 1, len(k));
    }
    return sigv4.uri_encode(k, true);
}

fn consul_req(
    c: ConsulClient,
    method: str,
    path: str,
    query: map[str]str,
    body: bytes,
    content_type: str,
    deadline: until,
) -> result[httpc.Response, str] {
    let qp: map[str]str = {};
    if len(c.config.datacenter) > 0 {
        qp["dc"] = c.config.datacenter;
    }
    if len(c.config.namespace) > 0 {
        qp["ns"] = c.config.namespace;
    }
    for k, v in query {
        qp[k] = v;
    }
    let url = c.config.endpoint + path;
    if len(qp) > 0 {
        url = url + "?" + sigv4.canonical_query(qp);
    }
    let req = httpc.new_request(method, url);
    req.body = body;
    req.max_redirects = 0;
    if len(c.config.ca_path) > 0 {
        req.ca_path = c.config.ca_path;
    }
    if len(c.config.token) > 0 {
        req.headers["X-Consul-Token"] = c.config.token;
    }
    if len(content_type) > 0 && len(body) > 0 {
        req.headers["Content-Type"] = content_type;
    }
    guard let resp = httpc.client_send(c.http, req, deadline) else |e| {
        return err("consul: request failed: " + e);
    }
    return ok(resp);
}

fn consul_index_header(resp: httpc.Response) -> int {
    let raw = httpc.header(resp, "x-consul-index") ?? "0";
    return to_int(strings.trim(raw)) ?? 0;
}

// --- Wire shapes ---

gc struct WireConsulKV {
    key: opt[str] `json:"Key"`,
    value: opt[str] `json:"Value"`,
    create_index: opt[int] `json:"CreateIndex"`,
    modify_index: opt[int] `json:"ModifyIndex"`,
    lock_index: opt[int] `json:"LockIndex"`,
    session: opt[str] `json:"Session"`,
}

gc struct WireConsulSession {
    id: opt[str] `json:"ID"`,
}

gc struct WireConsulServiceDef {
    id: opt[str] `json:"ID"`,
    service: opt[str] `json:"Service"`,
    address: opt[str] `json:"Address"`,
    port: opt[int] `json:"Port"`,
    tags: opt[[str]] `json:"Tags"`,
    meta: opt[map[str]str] `json:"Meta"`,
}

gc struct WireConsulNode {
    address: opt[str] `json:"Address"`,
}

gc struct WireConsulCheck {
    status: opt[str] `json:"Status"`,
}

gc struct WireConsulHealthEntry {
    node: opt[WireConsulNode] `json:"Node"`,
    service: opt[WireConsulServiceDef] `json:"Service"`,
    checks: opt[[WireConsulCheck]] `json:"Checks"`,
}

fn decode_consul_kvs(body: bytes) -> result[[KV], str] {
    let r: result[[WireConsulKV], str] = json.decode(to_str(body));
    guard let items = r else |e| { return err("consul: decode KV list: " + e); }
    let out: [KV] = [];
    for item in items {
        let val = b"";
        if let vraw = item.value {
            if len(vraw) > 0 {
                guard let dec = encoding.base64_decode(vraw) else |e| {
                    return err("consul: decode KV base64: " + e);
                }
                val = dec;
            }
        }
        push(out, KV {
            key: item.key ?? "",
            value: val,
            create_revision: item.create_index ?? 0,
            mod_revision: item.modify_index ?? 0,
            version: item.lock_index ?? 0,
            lease_or_session: item.session ?? "",
        });
    }
    return ok(out);
}

// --- KV operations ---

pub fn consul_put(c: ConsulClient, key: str, value: bytes, deadline: until) -> result[bool, str] {
    let q: map[str]str = {};
    guard let resp = consul_req(c, "PUT", "/v1/kv/" + consul_encode_key(key), q, value, "application/octet-stream", deadline) else |e| {
        return err(e);
    }
    if resp.status < 200 || resp.status >= 300 {
        return err("consul: HTTP " + to_str(resp.status) + ": " + strings.trim(to_str(resp.body)));
    }
    return ok(strings.trim(to_str(resp.body)) == "true");
}

// Compare-and-swap on ModifyIndex (pass modify_index == 0 to create only if absent).
pub fn consul_cas(c: ConsulClient, key: str, modify_index: int, value: bytes, deadline: until) -> result[bool, str] {
    let q: map[str]str = {"cas": to_str(modify_index)};
    guard let resp = consul_req(c, "PUT", "/v1/kv/" + consul_encode_key(key), q, value, "application/octet-stream", deadline) else |e| {
        return err(e);
    }
    if resp.status < 200 || resp.status >= 300 {
        return err("consul: HTTP " + to_str(resp.status) + ": " + strings.trim(to_str(resp.body)));
    }
    return ok(strings.trim(to_str(resp.body)) == "true");
}

pub fn consul_get(c: ConsulClient, key: str, deadline: until) -> result[opt[KV], str] {
    let q: map[str]str = {};
    guard let resp = consul_req(c, "GET", "/v1/kv/" + consul_encode_key(key), q, b"", "", deadline) else |e| {
        return err(e);
    }
    if resp.status == 404 {
        let no_kv: opt[KV] = none;
        return ok(no_kv);
    }
    if resp.status < 200 || resp.status >= 300 {
        return err("consul: HTTP " + to_str(resp.status) + ": " + strings.trim(to_str(resp.body)));
    }
    guard let kvs = decode_consul_kvs(resp.body) else |e| { return err(e); }
    if len(kvs) == 0 {
        let no_kv: opt[KV] = none;
        return ok(no_kv);
    }
    return ok(some(kvs[0]));
}

pub fn consul_get_prefix(c: ConsulClient, prefix: str, deadline: until) -> result[[KV], str] {
    let q: map[str]str = {"recurse": "true"};
    guard let resp = consul_req(c, "GET", "/v1/kv/" + consul_encode_key(prefix), q, b"", "", deadline) else |e| {
        return err(e);
    }
    if resp.status == 404 {
        let empty: [KV] = [];
        return ok(empty);
    }
    if resp.status < 200 || resp.status >= 300 {
        return err("consul: HTTP " + to_str(resp.status) + ": " + strings.trim(to_str(resp.body)));
    }
    return decode_consul_kvs(resp.body);
}

// Blocking-query watch on a key or prefix. Pass `wait_index` from the previous
// response's `index` and `wait_duration` such as `"30s"`.
pub fn consul_watch_kv(
    c: ConsulClient,
    key: str,
    wait_index: int,
    wait_duration: str,
    recurse: bool,
    deadline: until,
) -> result[ConsulWatchResult, str] {
    let q: map[str]str = {};
    if wait_index > 0 { q["index"] = to_str(wait_index); }
    if len(wait_duration) > 0 { q["wait"] = wait_duration; }
    if recurse { q["recurse"] = "true"; }
    guard let resp = consul_req(c, "GET", "/v1/kv/" + consul_encode_key(key), q, b"", "", deadline) else |e| {
        return err(e);
    }
    let idx = consul_index_header(resp);
    if resp.status == 404 {
        let empty: [KV] = [];
        return ok(ConsulWatchResult { index: idx, kvs: empty });
    }
    if resp.status < 200 || resp.status >= 300 {
        return err("consul: HTTP " + to_str(resp.status) + ": " + strings.trim(to_str(resp.body)));
    }
    guard let kvs = decode_consul_kvs(resp.body) else |e| { return err(e); }
    return ok(ConsulWatchResult { index: idx, kvs: kvs });
}

pub fn consul_delete(c: ConsulClient, key: str, recurse: bool, deadline: until) -> result[bool, str] {
    let q: map[str]str = {};
    if recurse { q["recurse"] = "true"; }
    guard let resp = consul_req(c, "DELETE", "/v1/kv/" + consul_encode_key(key), q, b"", "", deadline) else |e| {
        return err(e);
    }
    if resp.status < 200 || resp.status >= 300 {
        return err("consul: HTTP " + to_str(resp.status) + ": " + strings.trim(to_str(resp.body)));
    }
    return ok(strings.trim(to_str(resp.body)) == "true");
}

// --- Service registration & health discovery ---

pub fn consul_register_service(
    c: ConsulClient,
    inst: ServiceInstance,
    check_http_url: str,
    check_interval: str,
    deadline: until,
) -> result[bool, str] {
    let b = builder.new_str();
    b.write("{\"ID\":");
    b.write(json.encode(inst.id));
    b.write(",\"Name\":");
    b.write(json.encode(inst.name));
    if len(inst.address) > 0 {
        b.write(",\"Address\":");
        b.write(json.encode(inst.address));
    }
    if inst.port > 0 {
        b.write(",\"Port\":");
        b.write_int(inst.port);
    }
    if len(inst.tags) > 0 {
        b.write(",\"Tags\":");
        b.write(json.encode(inst.tags));
    }
    if len(inst.meta) > 0 {
        b.write(",\"Meta\":");
        b.write(json.encode(inst.meta));
    }
    if len(check_http_url) > 0 {
        let iv = check_interval;
        if len(iv) == 0 { iv = "10s"; }
        b.write(",\"Check\":{\"HTTP\":");
        b.write(json.encode(check_http_url));
        b.write(",\"Interval\":");
        b.write(json.encode(iv));
        b.write("}");
    }
    b.write("}");

    let q: map[str]str = {};
    guard let resp = consul_req(c, "PUT", "/v1/agent/service/register", q, to_bytes(b.finish()), "application/json", deadline) else |e| {
        return err(e);
    }
    if resp.status < 200 || resp.status >= 300 {
        return err("consul: HTTP " + to_str(resp.status) + ": " + strings.trim(to_str(resp.body)));
    }
    return ok(true);
}

pub fn consul_deregister_service(c: ConsulClient, service_id: str, deadline: until) -> result[bool, str] {
    let q: map[str]str = {};
    let path = "/v1/agent/service/deregister/" + sigv4.uri_encode(service_id, false);
    guard let resp = consul_req(c, "PUT", path, q, b"", "", deadline) else |e| { return err(e); }
    if resp.status < 200 || resp.status >= 300 {
        return err("consul: HTTP " + to_str(resp.status) + ": " + strings.trim(to_str(resp.body)));
    }
    return ok(true);
}

fn decode_consul_services(body: bytes) -> result[[ServiceInstance], str] {
    let r: result[[WireConsulHealthEntry], str] = json.decode(to_str(body));
    guard let entries = r else |e| { return err("consul: decode health entries: " + e); }
    let out: [ServiceInstance] = [];
    for entry in entries {
        let healthy = true;
        if let checks = entry.checks {
            for chk in checks {
                let st = chk.status ?? "";
                if st != "passing" {
                    healthy = false;
                }
            }
        }
        let node_addr = "";
        if let nd = entry.node {
            node_addr = nd.address ?? "";
        }
        if let svc = entry.service {
            let addr = svc.address ?? "";
            if len(addr) == 0 { addr = node_addr; }
            let empty_tags: [str] = [];
            let empty_meta: map[str]str = {};
            push(out, ServiceInstance {
                id: svc.id ?? "",
                name: svc.service ?? "",
                address: addr,
                port: svc.port ?? 0,
                tags: svc.tags ?? empty_tags,
                meta: svc.meta ?? empty_meta,
                healthy: healthy,
            });
        }
    }
    return ok(out);
}

pub fn consul_discover(
    c: ConsulClient,
    service_name: str,
    passing_only: bool,
    tag: str,
    deadline: until,
) -> result[[ServiceInstance], str] {
    let q: map[str]str = {};
    if passing_only { q["passing"] = "true"; }
    if len(tag) > 0 { q["tag"] = tag; }
    let path = "/v1/health/service/" + sigv4.uri_encode(service_name, false);
    guard let resp = consul_req(c, "GET", path, q, b"", "", deadline) else |e| { return err(e); }
    if resp.status < 200 || resp.status >= 300 {
        return err("consul: HTTP " + to_str(resp.status) + ": " + strings.trim(to_str(resp.body)));
    }
    return decode_consul_services(resp.body);
}

pub fn consul_watch_service(
    c: ConsulClient,
    service_name: str,
    passing_only: bool,
    wait_index: int,
    wait_duration: str,
    deadline: until,
) -> result[ConsulServiceWatch, str] {
    let q: map[str]str = {};
    if passing_only { q["passing"] = "true"; }
    if wait_index > 0 { q["index"] = to_str(wait_index); }
    if len(wait_duration) > 0 { q["wait"] = wait_duration; }
    let path = "/v1/health/service/" + sigv4.uri_encode(service_name, false);
    guard let resp = consul_req(c, "GET", path, q, b"", "", deadline) else |e| { return err(e); }
    if resp.status < 200 || resp.status >= 300 {
        return err("consul: HTTP " + to_str(resp.status) + ": " + strings.trim(to_str(resp.body)));
    }
    let idx = consul_index_header(resp);
    guard let insts = decode_consul_services(resp.body) else |e| { return err(e); }
    return ok(ConsulServiceWatch { index: idx, instances: insts });
}

// --- Sessions & distributed locks ---

pub fn consul_session_create(
    c: ConsulClient,
    name: str,
    ttl: str,
    behavior: str,
    deadline: until,
) -> result[str, str] {
    let beh = behavior;
    if len(beh) == 0 { beh = "release"; }
    let t = ttl;
    if len(t) == 0 { t = "30s"; }
    let body = "{\"Name\":" + json.encode(name) +
        ",\"TTL\":" + json.encode(t) +
        ",\"Behavior\":" + json.encode(beh) + "}";
    let q: map[str]str = {};
    guard let resp = consul_req(c, "PUT", "/v1/session/create", q, to_bytes(body), "application/json", deadline) else |e| {
        return err(e);
    }
    if resp.status < 200 || resp.status >= 300 {
        return err("consul: HTTP " + to_str(resp.status) + ": " + strings.trim(to_str(resp.body)));
    }
    let r: result[WireConsulSession, str] = json.decode(to_str(resp.body));
    guard let w = r else |e| { return err("consul: decode session create: " + e); }
    return ok(w.id ?? "");
}

pub fn consul_session_renew(c: ConsulClient, session_id: str, deadline: until) -> result[bool, str] {
    let q: map[str]str = {};
    let path = "/v1/session/renew/" + sigv4.uri_encode(session_id, false);
    guard let resp = consul_req(c, "PUT", path, q, b"", "", deadline) else |e| { return err(e); }
    if resp.status < 200 || resp.status >= 300 {
        return err("consul: HTTP " + to_str(resp.status) + ": " + strings.trim(to_str(resp.body)));
    }
    return ok(true);
}

pub fn consul_session_destroy(c: ConsulClient, session_id: str, deadline: until) -> result[bool, str] {
    let q: map[str]str = {};
    let path = "/v1/session/destroy/" + sigv4.uri_encode(session_id, false);
    guard let resp = consul_req(c, "PUT", path, q, b"", "", deadline) else |e| { return err(e); }
    if resp.status < 200 || resp.status >= 300 {
        return err("consul: HTTP " + to_str(resp.status) + ": " + strings.trim(to_str(resp.body)));
    }
    return ok(true);
}

pub fn consul_lock_acquire(
    c: ConsulClient,
    key: str,
    session_id: str,
    value: bytes,
    deadline: until,
) -> result[bool, str] {
    let q: map[str]str = {"acquire": session_id};
    guard let resp = consul_req(c, "PUT", "/v1/kv/" + consul_encode_key(key), q, value, "application/octet-stream", deadline) else |e| {
        return err(e);
    }
    if resp.status < 200 || resp.status >= 300 {
        return err("consul: HTTP " + to_str(resp.status) + ": " + strings.trim(to_str(resp.body)));
    }
    return ok(strings.trim(to_str(resp.body)) == "true");
}

pub fn consul_lock_release(
    c: ConsulClient,
    key: str,
    session_id: str,
    value: bytes,
    deadline: until,
) -> result[bool, str] {
    let q: map[str]str = {"release": session_id};
    guard let resp = consul_req(c, "PUT", "/v1/kv/" + consul_encode_key(key), q, value, "application/octet-stream", deadline) else |e| {
        return err(e);
    }
    if resp.status < 200 || resp.status >= 300 {
        return err("consul: HTTP " + to_str(resp.status) + ": " + strings.trim(to_str(resp.body)));
    }
    return ok(strings.trim(to_str(resp.body)) == "true");
}
