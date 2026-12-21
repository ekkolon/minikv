# minikv

minikv stores object bodies on nginx WebDAV servers and keeps their locations in
SQLite or an etcd cluster. A Rust coordinator handles writes, selects replicas
and routes reads. The frontend can stream a replica directly to the client.

Use minikv on a trusted network. **The coordinator and volumes have no built-in
authentication or TLS.** Anyone with access to a volume can read, replace or
delete its files. Keep the volumes private and enforce authentication and
authorization at the frontend. The Compose example binds to loopback.

## Try it locally

With Docker Compose v2, run these commands from the repository root.

```sh
docker compose up --build --wait
url=http://127.0.0.1:8080/photos/example.txt

curl -i -X PUT -H 'Content-Type: text/plain' --data-binary 'hello' "$url"
curl -i "$url"
curl -I "$url"
curl 'http://127.0.0.1:8080/photos/?list'
```

The PUT returns `201`. The GET returns `hello` with its media type and BLAKE3
digest. Repeating the PUT returns `403` because the key is already live.

The example enables deletion protection. Hide the object first, then remove its
replicas and live database entry. The recovery journal retains the tombstone.

```sh
curl -i -X UNLINK "$url"
curl -i -X DELETE "$url"
docker compose down
```

Compose uses named volumes for the database and three WebDAV servers.
`docker compose down` preserves them. All three replicas share the same host.

### Coordinator failover

For independent coordinator hosts and disks, follow the [multi-host guide](deploy/README.md).
It covers etcd, two ingress hosts, migration, fencing and recovery.

Local Compose starts two coordinators with `--wait-for-lock`. Only the
process holding the exclusive lock on `coordinator.lock` opens SQLite and
listens for requests. If it exits, the other process acquires the lock and
publishes a new Unix socket for nginx. Both use the same local directory and
settings. The frontend mounts only the socket directory, read-only.
In-progress uploads retain their committed parts.

Requests can fail during takeover. Check the key and its digest before retrying
an interrupted completion. A blocked process can keep the lock until it exits.
This setup tolerates a process crash. The host, disk and frontend remain shared
failure points. Do not put the database on a network filesystem or delete the
lock file. Stop **both** processes for maintenance.

```sh
docker compose stop frontend minikv standby
```

On Unix, `--socket PATH` replaces the TCP listener. Reserve the socket directory
for one cluster. The socket grants access to the process owner and its group.
Match the coordinator group to the nginx worker group (GID 101 in Compose).

## Build and run

Install Rust with rustup. The repository pins Rust 1.100.1. A C compiler and
CMake may be needed to build the TLS dependencies.

```sh
cargo build --locked --release --bin minikv
./target/release/minikv server --help
```

For a single-volume example on Linux, install nginx with the HTTP DAV module.
In one terminal, run the volume as an unprivileged user.

```sh
./scripts/volume ./data/volume1 8001
```

In a second terminal, start the coordinator. It listens on all IPv4 interfaces.
Restrict inbound connections before running it outside an isolated environment.

```sh
./target/release/minikv server --db ./data/metadata \
  --volumes 127.0.0.1:8001 --replicas 1 --subvolumes 1
```

In this mode, GET and HEAD return a `302` redirect. Use `curl -L` to follow it.
The volume serves raw bytes. Read the stored media type and digest from the
coordinator response before following the redirect.

### Configuration

The `server`, `rebuild` and `rebalance` commands share the following options.

| Option | Environment variable | Meaning |
| --- | --- | --- |
| `--db` | `MINIKV_DB` | Local metadata directory or cluster scratch directory |
| `--volumes` | `MINIKV_VOLUMES` | Required comma-separated list of distinct HTTP hosts with optional ports, without schemes or paths |
| `--replicas` | `MINIKV_REPLICAS` | Copies per object, from 1 to the volume count. Default 3 |
| `--subvolumes` | `MINIKV_SUBVOLUMES` | Shards per volume, from 1 to 256. Default 10. Use 1 for an unsharded layout |
| `--voltimeout` | `MINIKV_VOLTIMEOUT` | Positive HEAD timeout per replica. Default `1s`. Also accepts `500ms` or milliseconds as an integer |

Server options include `--port` (default 3000), `--protect`, `--checksum=false`
(checksums default to enabled) and `--verbose`. Run `minikv server --help` for
their environment variables.

- **Direct redirects** require clients to reach a read-only endpoint for each
  volume. Supply `--public-volumes` in the same order as `--volumes` to rewrite
  the hosts. An optional `--fallback` host receives redirects for absent keys.
  Hidden records and unavailable replicas never trigger a fallback.
- **Internal redirects** require `--accel-redirect` and a frontend such as
  [the nginx example](nginx/nginx-frontend.conf). Keep the internal location's
  host allowlist in sync with the volumes. The example reserves `/accel/` for
  internal requests. Run `minikv print-nginx-config` for the volume configuration.

## HTTP API

Use a nonempty UTF-8 path and percent-encode reserved characters. The coordinator
uses the decoded path without the leading slash as the key. Each request body
is limited to 2 MiB. Concurrent writes to the same key can return `409`.

| Request | Behavior |
| --- | --- |
| `PUT /key` | Store a nonempty body. Returns `201` after all replicas acknowledge it. Supply `Content-Type` to store the media type without parameters |
| `GET /key`, `HEAD /key` | Probe replicas in random order. Return `404` for a hidden or absent key, subject to fallback, and `503` if no recorded replica responds successfully |
| `UNLINK /key` | Hide the key and retain its files. Returns `204` |
| `DELETE /key` | Remove the files and record a tombstone. Returns `204`. With protection enabled, a live key returns `403` |
| `REBALANCE /key` | Reconcile one live key with the configured placement. Returns `204` on success |
| `GET /prefix?list` | List live keys matching the byte prefix |
| `GET /prefix?unlinked` | List hidden keys, including interrupted writes |
| `GET /bucket/?list-type=2&prefix=photos%2F` | Return matching bucket-relative keys as XML. Supports `max-keys` and `continuation-token` |
| `POST /prefix?delete` | Delete up to 1,000 relative keys in order. Stops on the first failure. Earlier deletions remain in effect |

JSON listings return `{"keys":["photos/a"],"next":"photos/b"}`. Pass the
URL-encoded `next` value as `start` to include that key on the next page.
An empty `next` ends the listing. The default and maximum page size is 1,000.
Use `limit` to request fewer keys. Listings can change between pages.

A batch delete body such as `<Delete><Object><Key>a</Key></Object></Delete>`
sent to `/photos?delete` targets `photos/a`. Protection applies to each key.

### Multipart uploads

The XML operations implement a subset of S3 request shapes. AWS request signing
and full S3 client compatibility are outside this API.

1. Send `POST /key?uploads` with the object's media type. Save the returned
   `UploadId`.
2. Send each nonempty part to `PUT /key?uploadId=ID&partNumber=N`. Use numbers
   from 1 through 10,000. Reusing a number replaces that part.
3. Send `POST /key?uploadId=ID` with the desired part numbers in strictly
   increasing order. For example, to concatenate parts 1 and 2, send the XML below.

```xml
<CompleteMultipartUpload>
  <Part><PartNumber>1</PartNumber></Part>
  <Part><PartNumber>2</PartNumber></Part>
</CompleteMultipartUpload>
```

Completion returns `201`. If replication fails, retry with the same upload ID.
Abort with `DELETE /key?uploadId=ID`. Sessions are bound to their key, survive a
restart and expire after one hour of inactivity. Expired parts are reclaimed
on startup and during subsequent uploads. A full pool returns `503`.

Each part can hold 2 MiB. The maximum object size is 20,000 MiB across 10,000
parts. The coordinator accepts up to 128 sessions. Local mode stores parts in
`uploads.sqlite3`. Cluster mode replicates parts to the volumes and commits
their descriptors in etcd. Set `--upload-budget` or
`MINIKV_UPLOAD_BUDGET` in bytes to limit staged data across all uploads. The
default is 32 GiB, with a minimum charge of 1 KiB per part.

Allow additional disk space for SQLite journals, indexes and one temporary
file per concurrent completion. Each completion verifies the selected parts,
writes them in order to the temporary file and streams it to each replica.
Provision the volume servers for the full object size as well.

## Storage and recovery

The following procedures use local SQLite storage. For cluster operations,
see [failover and recovery](deploy/README.md#failover-and-recovery).

Stop writes and back up the entire database directory and all volumes together.
Use a local filesystem with reliable file locking. The server checks SQLite
on startup and verifies each record when reading it. A new database requires
empty volumes. A storage error fails the request. Investigate disk errors
before retrying.

- **Write visibility.** A write first stores a hidden record, then sends the
  body to each volume and publishes the live record. Failed writes can leave
  hidden records and partial copies. Retry with the same placement or delete
  the hidden key. A PUT can reuse a hidden key. Protection only gates DELETE.
- **Integrity.** The coordinator records the BLAKE3 digest on write by default.
  `Content-Blake3` reports that stored digest. Reads probe with HEAD and stream
  from nginx without rehashing the body. Clients that need verification must
  compare the received bytes with the digest.
- **Placement.** Each new body has a unique generation under `objects/`.
  A delayed PUT or DELETE for an old generation cannot change its replacement.
  Keep volume addresses stable. They determine replica placement.
- **Recovery journal.** Before applying a metadata change locally, minikv writes
  an immutable, checksummed revision under `minikv-v1/` on the replica hosts.
  DELETE removes the bodies and records a tombstone. The journal retains key
  names, previous metadata and deletion history. It grows with every mutation.
  Include it in backups and restrict access like the database itself.

### Upgrade from LevelDB

Take a consistent backup of the database and volumes. Drain writes and count
all live and unlinked keys independently. Use a separate, empty destination
and the original volume addresses. The examples assume 120 records.

To have the new server wait for the old Rust server to exit, run the following
command, then stop the old server. Keep the old service from restarting.

```sh
./target/release/minikv server --db ./data/sqlite --wait-for-lock \
  --upgrade-from-leveldb ./data/leveldb --expected-keys 120 \
  --volumes 127.0.0.1:8001 --replicas 1 --subvolumes 1
```

The replacement waits for the LevelDB `LOCK` file, imports the records and
starts listening only after verification and journal publication. Allow
downtime for the import and a full read of every live replica. The server
keeps the legacy lock until it exits. After cutover, retire the old service
and remove `--upgrade-from-leveldb` and `--expected-keys` before restarting.
The upgrade command refuses an already populated destination.

To inspect the result before starting the server, use the offline command
instead. Use a complete copy of the stopped database, including `LOCK`.

```sh
./target/release/minikv migrate-leveldb --source ./backup/leveldb \
  --expected-keys 120 --db ./data/sqlite \
  --volumes 127.0.0.1:8001 --replicas 1 --subvolumes 1
```

Both paths scan a private copy and compare every entry to a point read.
They verify the live replicas, check stored digests and compute missing ones.
The legacy reader can skip damaged data. Check the result against your
inventory. If publication fails, restore the matching volume backup and retry
in a fresh directory. Never run two independent writers on the same volumes.

### Change replica placement

Keep old volumes reachable until migration succeeds. Stop all coordinators
and run `rebalance` with the existing database and the desired topology. For example,
after adding a second local volume on port 8002, run the following command.

```sh
./target/release/minikv rebalance --db ./data/metadata \
  --volumes 127.0.0.1:8001,127.0.0.1:8002 --replicas 2 --subvolumes 1
```

Restart the server with those same arguments. Rebalance skips hidden records,
checks copied data against any stored digest and retains the media type.
Resolve hidden records on retiring volumes before decommissioning them.
It uses HEAD for already balanced replicas. A nonzero exit indicates incomplete
work. Resolve the volume or database error and rerun the command.

### Recover from lost metadata

Prefer a consistent backup of both metadata and volumes. If the database is
lost, stop all coordinators and rebuild in an **empty, separate directory**.

```sh
./target/release/minikv rebuild --db ./data/recovered \
  --volumes 127.0.0.1:8001 --replicas 1 --subvolumes 1
```

Include all volumes that hold recovery records. The highest revision for each
key determines visibility, placement, digest and media type. Rebuild downloads
every live replica, compares the copies and checks any recorded digest. It
rejects conflicting revisions, incomplete live records and damaged journal
entries. Discard the destination after an error. A write interrupted after
publishing its journal may appear in a rebuild even if the client received
no response.

Losing every copy of a revision can erase evidence of a write or deletion.
Keep consistent backups of the entire cluster.

### Recover pre-journal volumes without LevelDB

Work on isolated copies. `salvage-legacy` indexes the Base64 filenames,
compares matching bodies across replicas and computes BLAKE3 digests. A
recomputed digest describes the surviving bytes. Only an independent digest
can tell you whether those bytes match the original.

**Recovered keys stay hidden by default.** A body alone cannot distinguish
a live key from an unlinked key or an interrupted write. To restore known
states and media types, supply a trusted JSON Lines inventory. Use one entry
per key, without a leading slash.

```jsonl
{"key":"photos/a.png","state":"live","content_type":"image/png"}
{"key":"photos/b.png","state":"unlinked"}
{"key":"photos/c.png","state":"deleted"}
```

```sh
./target/release/minikv salvage-legacy --db ./data/salvaged \
  --inventory ./backup/keys.jsonl \
  --volumes 127.0.0.1:8001 --replicas 1 --subvolumes 1
```

For `live` and `unlinked`, at least one body must exist. Optional `blake3`
values must be 64 hexadecimal digits and match every copy. A `deleted` entry
writes a tombstone without erasing any surviving file. Omitted keys stay
hidden. Duplicate entries, invalid metadata and conflicting copies stop the
import before publication. Omit `--inventory` to quarantine all keys. Review
them with `?unlinked` and repeat recovery on clean copies with the corrected
inventory. A volume without a journal cannot supply past revisions or a
missing media type.

## Development

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
cargo doc --locked --workspace --no-deps
```

Run `./scripts/test-compose` against a disposable Compose cluster to exercise
the frontend, replication, metadata headers, deletion and a 34 MiB upload.
On a fresh cluster, add `--failover` to kill the active coordinator midway
through the upload and verify that its peer completes the same session.

## License

[GNU General Public License v2.0](LICENSE)
