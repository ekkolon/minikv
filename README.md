# minikv

minikv stores object bodies on nginx WebDAV servers and keeps their locations in
one LevelDB database. A Rust coordinator handles writes, selects replicas and
routes reads. The frontend can stream a replica directly to the client.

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
replicas and metadata.

```sh
curl -i -X UNLINK "$url"
curl -i -X DELETE "$url"
docker compose down
```

Compose uses named volumes for the database and three WebDAV servers.
`docker compose down` preserves them. All three replicas share the same host.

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
| `--db` | `MINIKV_DB` | Required LevelDB directory |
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
| `DELETE /key` | Remove files and metadata. Returns `204`. With protection enabled, a live key returns `403` |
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

Completion returns `201`. A failed completion retains the parts for retry.
Abort with `DELETE /key?uploadId=ID`. Sessions are bound to their key and expire
after one hour of inactivity or a restart. The coordinator allows 128 sessions,
32 MiB per object and 64 MiB of staged parts, charging at least 1 KiB per part.
Completion buffers an additional copy. A full upload pool returns `503`.

## Storage and recovery

**Back up LevelDB and the volume data together.** The coordinator is a single
point of failure. If a database write fails, the coordinator refuses further
database operations until it is restarted. Check the disk and restore a known
good backup if needed. The LevelDB engine can report some table read failures
as missing keys, so a missing key alone does not establish that its data was
deleted.

Stop writes and take a consistent backup before upgrading or
changing placement. Run only one process against each database directory.

- **Write visibility.** A write first stores a hidden record, then sends the
  body to each volume and publishes the live record. Failed writes can leave
  hidden records and partial copies. Retry with the same placement or delete
  the hidden key. A PUT can reuse a hidden key. Protection only gates DELETE.
- **Integrity.** The coordinator records the BLAKE3 digest on write by default.
  `Content-Blake3` reports that stored digest. Reads probe with HEAD and stream
  from nginx without rehashing the body. Clients that need verification must
  compare the received bytes with the digest.
- **Placement.** The first two BLAKE3 digest bytes of the key select two
  directory levels. The remaining path is standard Base64 of the key. Embedded
  slashes can create subdirectories. New writes reject empty or oversized
  filename components. Keep volume names stable because placement depends on
  their exact spelling.

### Change replica placement

Keep old volumes reachable until migration succeeds. Stop the coordinator and
run `rebalance` with the existing database and the desired topology. For example,
after adding a second local volume on port 8002, run the following command.

```sh
./target/release/minikv rebalance --db ./data/metadata \
  --volumes 127.0.0.1:8001,127.0.0.1:8002 --replicas 2 --subvolumes 1
```

Restart the server with those same arguments. Rebalance skips hidden records,
checks copied data against any stored digest and retains the media type.
It uses HEAD for already balanced replicas. A nonzero exit indicates incomplete
work. Resolve the volume or database error and rerun the command.

### Recover from lost metadata

Prefer restoring a database backup. If none is available, stop the coordinator
and scan the nginx JSON directory listings into an **empty, separate directory**.

```sh
./target/release/minikv rebuild --db ./data/recovered \
  --volumes 127.0.0.1:8001 --replicas 1 --subvolumes 1
```

Discard partial output after an error. Rebuild cannot recover digests, media
types or deletion state. It can expose unlinked objects, stale copies and
interrupted writes. Inspect the recovered keys and verify replica contents
before serving the recovered database.

## Development

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
cargo doc --locked --workspace --no-deps
```

Run `./scripts/test-compose` against a disposable Compose cluster to exercise
the frontend, replication, metadata headers and protected deletion.

## License

[GNU General Public License v2.0](LICENSE)
