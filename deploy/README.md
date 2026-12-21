# Multi-host operation

Run two or more coordinators with separate local disks and a dedicated
three-member etcd cluster. Run the two ingress instances on different hosts.
Each coordinator must reach every WebDAV volume and etcd member. Keep volume
servers outside the coordinator failure domains if writes must continue during
the loss of a coordinator host. Writes require every selected replica.

## Prepare the catalog

1. Deploy [etcd](https://etcd.io/docs/v3.6/op-guide/clustering/) with one member
   per failure domain. Enable the v3 JSON gateway, peer TLS and client certificate
   authentication. Use a private CA, restrict network access to the coordinators
   and administrators, and give each coordinator its own client identity.
   Anyone with write access to this catalog can change ownership and metadata.
2. Record the decimal cluster ID from a trusted member. For example, run the
   following command with an administrative client certificate.

   ```sh
   curl -fsS --cacert ca.pem --cert client.pem --key client.key \
     -H 'Content-Type: application/json' -d '{"key":"eA=="}' \
     https://etcd-a.internal:2379/v3/kv/range | jq -r '.header.cluster_id'
   ```

3. Configure periodic compaction, monitor database size and quota alarms, and
   schedule snapshots. The catalog contains object metadata and multipart
   descriptors. Each committed part has a descriptor. The bytes are on the
   volume servers. Budget local scratch space for one full object per concurrent
   completion or replica repair.
4. Keep HTTP traffic between coordinators, ingress and volumes on an isolated
   network or an encrypted private overlay. The etcd client requires HTTPS
   outside loopback. `--etcd-ca` selects a private trust bundle and
   `--etcd-identity` reads a PEM certificate chain and unencrypted private key
   from one protected file.

## Start the coordinators

Install the binary at `/usr/local/bin/minikv` on each host. Create
`/etc/minikv/cluster.env` using your cluster ID and addresses. Use the same
settings on every host. The example uses HTTP redirects to read-only endpoints.

```ini
MINIKV_ETCD=https://etcd-a.internal:2379,https://etcd-b.internal:2379,https://etcd-c.internal:2379
MINIKV_ETCD_CLUSTER_ID=1234567890123456789
MINIKV_VOLUMES=volume-a.internal:8080,volume-b.internal:8080,volume-c.internal:8080
MINIKV_PUBLIC_VOLUMES=read-a.internal,read-b.internal,read-c.internal
MINIKV_REPLICAS=3
MINIKV_SUBVOLUMES=10
MINIKV_PORT=3000
```

Install the CA as `/etc/minikv/ca.pem` and the client identity as
`/etc/minikv/identity.pem` with mode 0600, owned by root. The supplied
[systemd unit](minikv.service) passes the identity through the service credential
directory. Each host needs its own scratch directory. The server refuses a
SQLite or LevelDB directory as cluster scratch.

For an empty installation, start with empty volumes. To **move an existing
installation**, finish or abort local multipart sessions and stop all local
coordinators. Take a consistent backup. For LevelDB, first follow the
[migration instructions](../README.md#upgrade-from-leveldb). Seed with the
latest SQLite directory on one host. With the environment above exported, run
as a service user with access to the offline database and credentials.

```sh
minikv server --db /var/lib/minikv-scratch --protect \
  --etcd-ca /etc/minikv/ca.pem --etcd-identity /etc/minikv/identity.pem \
  --etcd-seed /srv/offline/metadata
```

Wait for `GET /` on port 3000 to return `204`, then stop this one-time process.
An interrupted import can be retried with the same source. The catalog becomes
available only after import completes. Never restart a local writer against the
same volumes. Keep the offline copy for rollback with its matching volume backup.

Install and start the service on each host from the repository root.

```sh
sudo install -m 0644 deploy/minikv.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now minikv.service
```

Only the current owner listens on TCP. Standby services wait for ownership.
A candidate with different placement, protection, checksum, upload budget or
redirect settings exits before serving. To change those settings, stop all
writers, drain uploads and rebuild into a separate SQLite directory. Rebalance
there if necessary, then seed a fresh catalog. Keep the old cluster fenced off.

## Route traffic

Run [HAProxy](haproxy.cfg) on both ingress hosts with the following environment.
Change the bind address on each to match the private listener used by your edge.

```sh
export MINIKV_BIND=127.0.0.1:8080
export MINIKV_COORDINATOR_A=coordinator-a.internal:3000
export MINIKV_COORDINATOR_B=coordinator-b.internal:3000
haproxy -c -f deploy/haproxy.cfg
haproxy -db -f deploy/haproxy.cfg
```

Configure clients or a redundant authenticated edge to use **both** ingress
addresses. A client pinned to one dead address cannot fail over. Restrict direct
access to port 3000. Redirect targets must serve only authorized object GET and
HEAD requests. Block directory listings, staging paths, recovery journals and
WebDAV methods. Redirects use HTTP. For browser-facing HTTPS deployments use
`--accel-redirect` on all coordinators and an nginx frontend on each ingress
host. Adapt the [nginx example](../nginx/nginx-frontend.conf) to proxy to the
local HAProxy listener and update the internal volume allowlist and DNS resolver.

## Failover and recovery

The coordinator renews a 12-second lease every three seconds. Every catalog
transaction compares the current owner's random token. When a coordinator
pauses past expiry, it cannot publish new records after another takes over.
A failed renewal or uncertain transaction ends the process. The supervisor
starts a new candidate. Allow time for lease expiry, election and health checks.
Check a key and digest before retrying a request interrupted during publication.

With fewer than two of three members available, requests fail closed. Restore
quorum before resuming. Never start a second independent cluster against live
volumes. If the catalog is lost, isolate the old members and coordinators,
[rebuild from the complete volume set](../README.md#recover-from-lost-metadata)
and seed an empty cluster. A volume-only rebuild recovers committed objects.
Multipart sessions need their matching catalog. Restore snapshots only with
matching volumes and update the pinned cluster ID after disaster recovery.

## Test locally

On Linux, install etcd 3.5, nginx with DAV, HAProxy 3, OpenSSL and Python 3.
Run as an unprivileged user with loopback ports 22379–22602 available.

```sh
cargo build --locked
scripts/test-cluster target/debug/minikv
```

The test creates disposable certificates, three etcd members, three volumes,
two ingress processes and two coordinators. It pauses the owner, kills one
member and one ingress, resumes the old owner, verifies multipart completion,
removes quorum and checks recovery from the volume journals.
