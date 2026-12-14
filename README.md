# discovery

An **etcd v3** and **Consul v1** client package for slang: key/value stores,
compare-and-swap, leases/sessions, watches, distributed locks, and service
discovery in one package with shared `KV`, `WatchEvent`, and `ServiceInstance`
types.

Needs slang 0.3.0 or later.

```
pkg discovery git https://github.com/dolphlabs/discovery.git tag v0.1.0 dir src/discovery
```

## etcd v3 (HTTP/JSON gRPC-gateway)

```slang
import "discovery";
import "proc";
import "time";

let dl = until_of(time.mono() + 5_000_000_000);
guard let c = discovery.etcd_from_env(proc.getenv) else |e| { panic(e); }

guard let lease = discovery.etcd_lease_grant(c, 30, dl) else |e| { panic(e); }
let _ = discovery.etcd_put(c, "/app/config", b"v1", lease.id, dl);
let kv = discovery.etcd_get(c, "/app/config", dl);
let ok_cas = discovery.etcd_cas(c, "/app/config", 1, b"v2", "", dl);
let watch = discovery.etcd_watch_prefix(c, "/app/", 0, dl);
let svcs = discovery.etcd_discover(c, "/services", "api", dl);
discovery.etcd_close(c);
```

- `etcd_from_env` reads `ETCD_ENDPOINTS` (comma-separated, default `http://127.0.0.1:2379`), `ETCD_USER`, `ETCD_PASSWORD`, `ETCD_TOKEN`, `ETCD_CA_PATH`.
- Supports multi-endpoint failover, `etcd_authenticate`, `etcd_put`, `etcd_get`, `etcd_get_prefix`, `etcd_delete`, `etcd_delete_prefix`, `etcd_cas`, `etcd_lease_grant` / `keepalive` / `revoke`, `etcd_watch_prefix`, `etcd_register_service`, and `etcd_discover`.

## Consul v1 (HTTP API)

```slang
import "discovery";
import "proc";
import "time";

let dl = until_of(time.mono() + 5_000_000_000);
guard let c = discovery.consul_from_env(proc.getenv) else |e| { panic(e); }

let _ = discovery.consul_put(c, "app/flag", b"on", dl);
let kv = discovery.consul_get(c, "app/flag", dl);
let watch = discovery.consul_watch_kv(c, "app/flag", 0, "30s", false, dl);
let svcs = discovery.consul_discover(c, "billing", true, "", dl);

guard let sid = discovery.consul_session_create(c, "leader", "30s", "release", dl) else |e| { panic(e); }
let locked = discovery.consul_lock_acquire(c, "locks/leader", sid, b"node-1", dl);
discovery.consul_close(c);
```

- `consul_from_env` reads `CONSUL_HTTP_ADDR` (default `http://127.0.0.1:8500`), `CONSUL_HTTP_SSL`, `CONSUL_HTTP_TOKEN`, `CONSUL_DATACENTER`, `CONSUL_NAMESPACE`, `CONSUL_CACERT`.
- Supports `consul_put`, `consul_cas`, `consul_get`, `consul_get_prefix`, `consul_watch_kv` (blocking queries with `X-Consul-Index`), `consul_delete`, `consul_register_service`, `consul_deregister_service`, `consul_discover`, `consul_watch_service`, `consul_session_create` / `renew` / `destroy`, and `consul_lock_acquire` / `release`.

`make test` runs unit and in-process mock-server tests for both etcd and Consul. MIT licence.
