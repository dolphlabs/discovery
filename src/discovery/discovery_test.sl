import "encoding";
import "http";
import "json";
import "net";
import "strings";
import "time";

fn test_prefix_range_end() {
    assert(prefix_range_end(b"/svc/") == b"/svc0");
    assert(prefix_range_end(b"a") == b"b");
    assert(prefix_range_end(b"") == b"\x00");
    assert(prefix_range_end(b"\xff\xff") == b"\x00");
}

fn read_req(fd: i32) -> opt[http.Request] {
    let dl = until_of(time.mono() + 5_000_000_000);
    let buf = b"";
    for _i in 0..64 {
        let rr = net.recv_until(fd, 65536, dl);
        guard let ch = rr else { return none; }
        if len(ch) == 0 { return none; }
        buf = buf + ch;
        let pr = http.parse(buf);
        if let req = pr { return some(req); }
    }
    return none;
}

fn write_resp(fd: i32, status: int, status_text: str, extra: [str], body: bytes) {
    let out = "HTTP/1.1 " + to_str(status) + " " + status_text + "\r\nContent-Type: application/json\r\n";
    for h in extra {
        out = out + h + "\r\n";
    }
    out = out + "Content-Length: " + to_str(len(body)) + "\r\nConnection: close\r\n\r\n";
    let _ = net.send(fd, to_bytes(out) + body);
}

// --- Mock etcd v3 server ---

gc struct EtcdMock {
    lock: mutex,
    last_auth: str,
}

fn handle_etcd_conn(fd: i32, st: EtcdMock) {
    defer net.close(fd);
    guard let req = read_req(fd) else { return; }
    mutex_lock(st.lock);
    st.last_auth = http.header_or(req, "authorization", "");
    mutex_unlock(st.lock);

    let k64 = encoding.base64_encode(b"/app/config");
    let v64 = encoding.base64_encode(b"v1");
    let svc_k64 = encoding.base64_encode(b"/services/api/api-1");
    let svc_v64 = encoding.base64_encode(b"{\"id\":\"api-1\",\"name\":\"api\",\"address\":\"10.0.0.5\",\"port\":8080,\"tags\":[\"v1\"],\"meta\":{\"region\":\"eu\"},\"healthy\":true}");

    if req.path == "/v3/auth/authenticate" {
        write_resp(fd, 200, "OK", [], to_bytes("{\"token\":\"tok-xyz\"}"));
        return;
    }
    if req.path == "/v3/kv/put" {
        write_resp(fd, 200, "OK", [], to_bytes("{\"header\":{\"revision\":\"11\"}}"));
        return;
    }
    if req.path == "/v3/kv/range" {
        let body = to_str(req.body);
        if strings.contains(body, "range_end") {
            write_resp(fd, 200, "OK", [], to_bytes("{\"header\":{\"revision\":\"12\"},\"kvs\":[{\"key\":\"" + svc_k64 + "\",\"value\":\"" + svc_v64 + "\",\"create_revision\":\"10\",\"mod_revision\":\"12\",\"version\":\"1\",\"lease\":\"999\"}]}"));
            return;
        }
        write_resp(fd, 200, "OK", [], to_bytes("{\"header\":{\"revision\":\"11\"},\"kvs\":[{\"key\":\"" + k64 + "\",\"value\":\"" + v64 + "\",\"create_revision\":\"10\",\"mod_revision\":\"11\",\"version\":\"2\"}]}"));
        return;
    }
    if req.path == "/v3/kv/deleterange" {
        write_resp(fd, 200, "OK", [], to_bytes("{\"deleted\":\"1\"}"));
        return;
    }
    if req.path == "/v3/kv/txn" {
        write_resp(fd, 200, "OK", [], to_bytes("{\"succeeded\":true}"));
        return;
    }
    if req.path == "/v3/lease/grant" {
        write_resp(fd, 200, "OK", [], to_bytes("{\"ID\":\"999\",\"TTL\":\"30\"}"));
        return;
    }
    if req.path == "/v3/lease/keepalive" {
        write_resp(fd, 200, "OK", [], to_bytes("{\"result\":{\"ID\":\"999\",\"TTL\":\"30\"}}"));
        return;
    }
    if req.path == "/v3/lease/revoke" {
        write_resp(fd, 200, "OK", [], to_bytes("{}"));
        return;
    }
    if req.path == "/v3/watch" {
        let chunk = "{\"result\":{\"header\":{\"revision\":\"15\"},\"events\":[{\"type\":\"PUT\",\"kv\":{\"key\":\"" + k64 + "\",\"value\":\"" + v64 + "\",\"mod_revision\":\"15\"}},{\"type\":\"DELETE\",\"kv\":{\"key\":\"" + k64 + "\",\"mod_revision\":\"16\"}}]}}\n";
        write_resp(fd, 200, "OK", [], to_bytes(chunk));
        return;
    }
    write_resp(fd, 404, "Not Found", [], to_bytes("{\"error\":\"not found\"}"));
}

fn serve_etcd(lfd: i32, st: EtcdMock) {
    for _i in 0..20 {
        let ar = net.accept(lfd);
        guard let cfd = ar else { return; }
        handle_etcd_conn(cfd, st);
    }
}

fn test_etcd_end_to_end() {
    guard let lfd = net.listen(0) else |e| { panic(e); }
    defer net.close(lfd);
    guard let port = net.port(lfd) else |e| { panic(e); }

    let st = EtcdMock { lock: make_mutex(), last_auth: "" };
    spawn serve_etcd(lfd, st);

    let dl = until_of(time.mono() + 5_000_000_000);
    // Multi-endpoint failover (port 1 dead -> live mock).
    guard let c = etcd_connect("http://127.0.0.1:1,http://127.0.0.1:" + to_str(port)) else |e| { panic(e); }
    defer etcd_close(c);

    guard let tok = etcd_authenticate(c, "root", "pw", dl) else |e| { panic(e); }
    assert(tok == "tok-xyz");

    // Put / Get / CAS / Delete (on single live endpoint for writes).
    guard let c1 = etcd_connect("http://127.0.0.1:" + to_str(port)) else |e| { panic(e); }
    defer etcd_close(c1);
    c1.token = tok;

    guard let lease = etcd_lease_grant(c1, 30, dl) else |e| { panic(e); }
    assert(lease.id == "999" && lease.ttl == 30);
    assert(st.last_auth == "tok-xyz");
    assert((etcd_lease_keepalive(c1, lease.id, dl) ?? 0) == 30);

    guard let rev = etcd_put(c1, "/app/config", b"v1", lease.id, dl) else |e| { panic(e); }
    assert(rev == 11);

    guard let kv_opt = etcd_get(c, "/app/config", dl) else |e| { panic(e); }
    guard let kv = kv_opt else { panic("expected kv"); }
    assert(kv.key == "/app/config" && kv.value == b"v1" && kv.mod_revision == 11);

    assert(etcd_cas(c1, "/app/config", 11, b"v2", "", dl) ?? false);
    assert((etcd_delete(c1, "/app/config", dl) ?? 0) == 1);

    // Watch prefix.
    guard let wr = etcd_watch_prefix(c, "/app/", 10, dl) else |e| { panic(e); }
    assert(wr.revision == 15 && len(wr.events) == 2);
    assert(wr.events[0].kind == EventKind.Put && wr.events[1].kind == EventKind.Delete);

    // Service registration & discovery.
    let meta: map[str]str = {"region": "eu"};
    let inst = ServiceInstance {
        id: "api-1",
        name: "api",
        address: "10.0.0.5",
        port: 8080,
        tags: ["v1"],
        meta: meta,
        healthy: true,
    };
    guard let _srev = etcd_register_service(c1, "/services", inst, lease.id, dl) else |e| { panic(e); }
    guard let found = etcd_discover(c, "/services", "api", dl) else |e| { panic(e); }
    assert(len(found) == 1 && found[0].id == "api-1" && found[0].address == "10.0.0.5" && found[0].port == 8080);

    assert(etcd_lease_revoke(c1, lease.id, dl) ?? false);
}

// --- Mock Consul v1 server ---

gc struct ConsulMock {
    lock: mutex,
    last_token: str,
    last_path: str,
}

fn handle_consul_conn(fd: i32, st: ConsulMock) {
    defer net.close(fd);
    guard let req = read_req(fd) else { return; }
    mutex_lock(st.lock);
    st.last_token = http.header_or(req, "x-consul-token", "");
    st.last_path = req.path;
    mutex_unlock(st.lock);

    let v64 = encoding.base64_encode(b"hello");
    if strings.has_prefix(req.path, "/v1/kv/missing") {
        write_resp(fd, 404, "Not Found", ["X-Consul-Index: 5"], b"");
        return;
    }
    if strings.has_prefix(req.path, "/v1/kv/") && req.method == "PUT" {
        write_resp(fd, 200, "OK", [], b"true");
        return;
    }
    if strings.has_prefix(req.path, "/v1/kv/") && req.method == "GET" {
        let body = "[{\"Key\":\"app/flag\",\"Value\":\"" + v64 + "\",\"CreateIndex\":1,\"ModifyIndex\":7,\"LockIndex\":1,\"Session\":\"sess-1\"}]";
        write_resp(fd, 200, "OK", ["X-Consul-Index: 7"], to_bytes(body));
        return;
    }
    if strings.has_prefix(req.path, "/v1/kv/") && req.method == "DELETE" {
        write_resp(fd, 200, "OK", [], b"true");
        return;
    }
    if strings.has_prefix(req.path, "/v1/agent/service/register") || strings.has_prefix(req.path, "/v1/agent/service/deregister/") {
        write_resp(fd, 200, "OK", [], b"");
        return;
    }
    if strings.has_prefix(req.path, "/v1/health/service/billing") {
        let body = "[{\"Node\":{\"Address\":\"10.0.1.2\"},\"Service\":{\"ID\":\"billing-1\",\"Service\":\"billing\",\"Address\":\"10.0.1.2\",\"Port\":9000,\"Tags\":[\"primary\"],\"Meta\":{\"env\":\"prod\"}},\"Checks\":[{\"Status\":\"passing\"}]}]";
        write_resp(fd, 200, "OK", ["X-Consul-Index: 42"], to_bytes(body));
        return;
    }
    if strings.has_prefix(req.path, "/v1/session/create") {
        write_resp(fd, 200, "OK", [], b"{\"ID\":\"sess-1\"}");
        return;
    }
    if strings.has_prefix(req.path, "/v1/session/renew/") || strings.has_prefix(req.path, "/v1/session/destroy/") {
        write_resp(fd, 200, "OK", [], b"true");
        return;
    }
    write_resp(fd, 404, "Not Found", [], b"not found");
}

fn serve_consul(lfd: i32, st: ConsulMock) {
    for _i in 0..20 {
        let ar = net.accept(lfd);
        guard let cfd = ar else { return; }
        handle_consul_conn(cfd, st);
    }
}

fn test_consul_end_to_end() {
    guard let lfd = net.listen(0) else |e| { panic(e); }
    defer net.close(lfd);
    guard let port = net.port(lfd) else |e| { panic(e); }

    let st = ConsulMock { lock: make_mutex(), last_token: "", last_path: "" };
    spawn serve_consul(lfd, st);

    let cfg = consul_default_config("http://127.0.0.1:" + to_str(port));
    cfg.token = "acl-secret";
    cfg.datacenter = "dc1";
    guard let c = consul_new_client(cfg) else |e| { panic(e); }
    defer consul_close(c);
    let dl = until_of(time.mono() + 5_000_000_000);

    // KV CRUD + CAS + blocking watch.
    assert(consul_put(c, "app/flag", b"hello", dl) ?? false);
    assert(st.last_token == "acl-secret");
    assert(strings.contains(st.last_path, "dc=dc1"), st.last_path);

    assert(consul_cas(c, "app/flag", 7, b"hello2", dl) ?? false);
    assert(strings.contains(st.last_path, "cas=7"), st.last_path);

    guard let kv_opt = consul_get(c, "app/flag", dl) else |e| { panic(e); }
    guard let kv = kv_opt else { panic("expected consul kv"); }
    assert(kv.key == "app/flag" && kv.value == b"hello" && kv.mod_revision == 7);

    guard let miss = consul_get(c, "missing", dl) else |e| { panic(e); }
    if let _x = miss { panic("expected none for 404"); }

    guard let w = consul_watch_kv(c, "app/flag", 6, "30s", false, dl) else |e| { panic(e); }
    assert(w.index == 7 && len(w.kvs) == 1);
    assert(strings.contains(st.last_path, "index=6") && strings.contains(st.last_path, "wait=30s"), st.last_path);

    assert(consul_delete(c, "app/flag", false, dl) ?? false);

    // Service registration, health discovery, blocking service watch.
    let meta: map[str]str = {"env": "prod"};
    let inst = ServiceInstance {
        id: "billing-1",
        name: "billing",
        address: "10.0.1.2",
        port: 9000,
        tags: ["primary"],
        meta: meta,
        healthy: true,
    };
    assert(consul_register_service(c, inst, "http://10.0.1.2:9000/health", "10s", dl) ?? false);
    guard let svcs = consul_discover(c, "billing", true, "primary", dl) else |e| { panic(e); }
    assert(len(svcs) == 1 && svcs[0].id == "billing-1" && svcs[0].port == 9000 && svcs[0].healthy == true);

    guard let sw = consul_watch_service(c, "billing", true, 41, "30s", dl) else |e| { panic(e); }
    assert(sw.index == 42 && len(sw.instances) == 1);
    assert(consul_deregister_service(c, "billing-1", dl) ?? false);

    // Sessions & distributed lock.
    guard let sid = consul_session_create(c, "leader-lock", "30s", "release", dl) else |e| { panic(e); }
    assert(sid == "sess-1");
    assert(consul_lock_acquire(c, "locks/leader", sid, b"node-1", dl) ?? false);
    assert(consul_session_renew(c, sid, dl) ?? false);
    assert(consul_lock_release(c, "locks/leader", sid, b"node-1", dl) ?? false);
    assert(consul_session_destroy(c, sid, dl) ?? false);
}
