# Loams: run it yourself

Everything in Loams runs on your machine or on VMs you own, the console
included: from 0.1.2 the engine serves the console that ships in its image at
`https://loams.<tailnet>.ts.net/ui/`, next to its API, so the console is
same-origin with your engine and reachable only on your tailnet. Loams Desktop
carries the same console and connects to the same URL (the 0.1.1 images do
not serve `/ui/`). Ostrium hosts nothing you need:
`auth.loams.dev` for `oidc` mode is planned and does not answer yet, so use an
issuer of your own. The hosted console at console.loams.dev is
retired (design 78); to try Loams without running anything, see
[loams.dev/cloud](https://loams.dev/cloud).

```
 browser or Loams Desktop ── your OIDC issuer (oidc mode only; OIDC, PKCE)
    │
    └─ your device's Tailscale client ══ tailnet ══ tailscale sidecar ─┐
                                    (loams netns: engine + sidecar only)│
          loams engine: API + console at /ui/, tailscale listener :7781 ◄┘
    ─────────────── compose network ───────────────
      agentd
      with profiles: pd · tikv (`tikv`) · iggy · kafka-gateway (`kafka`) ·
      connect (`connectors`) · browser (`browser`) · openfga (`authz`)
```

The engine is never on the public internet: the only way in is the Tailscale
sidecar, which joins your own Tailscale tailnet and proxies `https://loams.<tailnet>.ts.net` to the engine's
tailscale listener (`LOAMS_TAILSCALE_LISTEN`, `127.0.0.1:7781`). Only the
engine and the sidecar share that network namespace; every other service is on
the compose network and cannot reach the engine's loopback listeners.
No service binds a host port on `0.0.0.0` by default.

## Images

Built by [`build.sh`](build.sh) from `Containerfile.<name>` and published to
`ghcr.io/ostrium-labs` as `:<version>`, `:<major>.<minor>` and `:latest` (a
prerelease gets `:preview` instead), for linux/amd64 and
linux/arm64. Each runs as uid 10001 on debian-slim, with tini as PID 1 and a
healthcheck.

| Image | Contains |
|---|---|
| `loams` | the engine, features `graph,git,tikv,pgwire,mysql-wire,stream-grpc` (plus the defaults) |
| `loams-fabric` | `loams-fabric connect`, the native connector runtime (`--profile connectors`) |
| `loams-agentd` | the agent daemon |

```sh
deploy/release/build.sh loams                        # both platforms, local manifest list
deploy/release/build.sh --platforms linux/amd64 loams
deploy/release/build.sh --version 0.1.4 --push   # CI on a tag
```

## On this machine

```sh
cd deploy/release
cp .env.example .env            # set TS_AUTHKEY and LOAMS_SETUP_TOKEN; see the comments
docker compose up -d            # the light default (below)
docker compose logs tailscale   # the node name, or a login URL
```

The default stack is light enough for a laptop or one small VM: about 8 GB of
images and 1 GB of RAM at idle (measured on 0.1.0 images). It runs

- the engine (`loams`, with `migrate` first) on its embedded metastore
  (openraft + redb), with Git and Graph, all in the `loams-data` volume, and
  the bucket a local folder (`LOAMS_BUCKET=file:///var/lib/loams/bucket`);
- `agentd`, and the `tailscale` sidecar.

It is one node on one disk: nothing is replicated, so back up the volumes (see
[Durability](../../docs/release/preview.md#durability-of-the-default-stack)).

Profiles add the rest. Set them in `.env` as `COMPOSE_PROFILES`
(comma-separated), not with `--profile` on the command line, so that the
engine, `migrate` and `loams upgrade` all see the same set:

| Profile | Adds |
|---|---|
| `tikv` | PD and TiKV: the engine's metastore on TiKV (keyspace `loams_meta`) for scale. TiKV alone idles near 1.8 GB of RAM |
| `kafka` | preview: Kafka clients on 127.0.0.1:9093, through the Kafka gateway of Ostrium's Iggy fork |
| `connectors` | preview: `loams-fabric connect`, native connectors between Loams streams and outside systems (instance files in `connect/instances`) |
| `browser` | preview: Obscura, the agents' headless browser service ([deploy/browser](../browser)) |
| `console` | optional: a console on an origin of its own (the engine already serves one at `/ui/`), from `LOAMS_CONSOLE_DIR`, with `/config.json` built from `LOAMS_ENGINE_URL`, `LOAMS_AUTH_ISSUER` and `LOAMS_AUTH_CLIENT_ID`; its origin must be in `LOAMS_CORS_ORIGINS` |
| `authz` | preview: OpenFGA (SQLite, one user's install) for `LOAMS_AUTHZ=openfga`, below |
| `headscale` | coming soon, unsupported |

Choose `tikv` before the first start: a stack's data stays on the store it
started on. The engine records its store in the `loams-data` volume and
refuses to start on the other one (it would see an empty catalog beside the
data). Moving a stack between them is a dump and restore, not a setting.

Open the console at `https://loams.<tailnet>.ts.net/ui/` from a device on the
tailnet, or add that URL as a server in Loams Desktop. With `--profile console`,
set that console's `LOAMS_ENGINE_URL` to `https://loams.<tailnet>.ts.net`.
Stop with `docker compose --profile '*' down`; add `--volumes` to delete the
data.

### Auth

The engine reads `LOAMS_AUTH_MODE` (`tailscale`, `oidc`, `apikey`, or `off`,
which serves loopback only). The default is `tailscale`: the engine trusts the
`Tailscale-User-Login` headers that the sidecar's `tailscale serve` proxy adds,
on `LOAMS_TAILSCALE_LISTEN` (`127.0.0.1:7781`) only. That listener is the serve
target and nothing else, and no container but the sidecar shares the engine's
network namespace. `oidc` checks JWTs from
`LOAMS_OIDC_ISSUER` (the default `https://auth.loams.dev` does not answer yet; set your own) against its JWKS with
audience `LOAMS_OIDC_AUDIENCE`; `apikey` checks hashed keys in
`LOAMS_API_KEYS_FILE`, which compose points at `secrets/api-keys` (see [API
keys](#api-keys)). See `.env.example`.

With any mode but `off`, first-run setup (the console's setup page, which
creates the org and its owner) needs `LOAMS_SETUP_TOKEN` in `.env` or in
`secrets/engine.env` (`openssl rand -hex 32`); without it setup is refused. Setup runs once. See
"First-run setup" in [docs/release/preview.md](../../docs/release/preview.md#first-run-setup).

In the compose bundle, `console/dist` is the console built from the release's
commit, which `--profile console` serves. In a clone (and in older bundles) it
holds a placeholder page: build the console for the root path
(`cd web && LOAMS_UI_BASE=/ pnpm build`) and set `LOAMS_CONSOLE_DIR` to
`web/apps/console/dist`.

#### API keys

`secrets/api-keys` holds the API keys' hashes, one per line: `apikey` mode
needs it, and `oidc` mode also takes keys from it when it exists. The engine
reads it as uid and gid 10001, through the read-only `./secrets` mount, and
picks up appended keys without a restart. `loams auth new-key --append`
creates the file as you, mode 0600, which the engine cannot read: give it to
the engine's group, read-only, and keep it yours, so that you can still append
keys and nobody else on the machine can read them.

```sh
loams auth new-key --label cli --append secrets/api-keys   # prints the key, once
sudo chgrp 10001 secrets/api-keys               # rootful Docker, or
podman unshare chgrp 10001 secrets/api-keys     # rootless Podman
chmod 0640 secrets/api-keys
```

The group is the engine's gid as this machine sees it. Under rootful Docker
that is 10001. Under rootless Podman your user is the containers' root and
their gid 10001 is one of your subordinate gids, which `podman unshare` names
for you. With Docker's `userns-remap` it is the first gid of the `dockremap`
range in `/etc/subgid` plus 10001. Appending keys later keeps the file's group
and mode. Keep `secrets/` searchable by the engine (it is 0755 in the bundle),
and do not make the file world-readable.

An engine that cannot read the file says so in its log, with the uid and gid
it runs as and the file's owner and mode as it sees them, and refuses to start;
in `oidc` mode, when it cannot see the file at all (missing, or `secrets/` not
searchable), it starts with API keys off instead.

#### Authorization (`LOAMS_AUTHZ`)

Every check the engine makes is a `can_*` relation of model v1
([deploy/openfga](../openfga), design 76). By default (`LOAMS_AUTHZ=builtin`)
the engine answers it itself, from its own members, projects and grants:
nothing else runs.

The `authz` profile (preview) adds OpenFGA v1.22.0, its official image pinned
by digest, on SQLite in the `openfga-data` volume. SQLite is for one user's
install; a multi-user install runs OpenFGA on Postgres (the Helm values in
[deploy/openfga/helm](../openfga/helm)). OpenFGA's own check caches are off:
the engine keeps one decision cache of 5 s.

```sh
# .env
COMPOSE_PROFILES=authz          # with any others, comma-separated
LOAMS_AUTHZ_OPENFGA_KEY=...     # openssl rand -hex 32
```

OpenFGA, its migration and `openfga-init` sit on the `authz` network, which
has no route out and which only they and the engine join; nothing is
published, and every call needs the key (OpenFGA refuses to start without
one). `openfga-init` creates the `loams` store, writes model v1
(`config/openfga-model.json`) when it changed, and records the store and
model ids in the `authz` volume. With `LOAMS_AUTHZ=openfga` the engine reads
them from there, unless `.env` sets `LOAMS_AUTHZ_OPENFGA_STORE` and
`LOAMS_AUTHZ_OPENFGA_MODEL`.

Leave `LOAMS_AUTHZ` on `builtin` for now: OpenFGA's tuples come from the
identity sync (plan IA1, IA3), and until it runs an engine on OpenFGA grants
nothing to anyone but the operator's own credentials.

### Headscale (coming soon, unsupported)

The supported setup is your own Tailscale tailnet, with the console your engine
serves at `/ui/` or Loams Desktop. The hosted console that could not reach a
Headscale tailnet is retired, but the `headscale` profile has not been tested
end to end with the engine-served console yet, so it stays unsupported; the
steps below are for trying it.

```sh
# .env: HEADSCALE_SERVER_URL=https://hs.example.com, TS_LOGIN_SERVER=the same,
#       TS_SERVE_MODE=http, HEADSCALE_BIND=0.0.0.0 (behind TLS) to let devices join
docker compose --profile headscale up -d headscale
docker compose exec headscale headscale users create loams
docker compose exec headscale headscale users list            # its id
docker compose exec headscale headscale preauthkeys create --user <id> --reusable
# put the key in TS_AUTHKEY, then
docker compose up -d loams tailscale
```

Headscale issues no HTTPS certificates, so the engine is served over plain
HTTP on the tailnet (`TS_SERVE_MODE=http`, inside WireGuard). The console the
engine serves at `http://loams.<tailnet>/ui/` is same-origin with it, so it
works there; a console served over HTTPS from another origin cannot call it
(mixed content).

## Upgrading

From 0.1.0-preview.2, `loams upgrade` upgrades this stack in place, one release at a
time, with a snapshot first:

```sh
loams upgrade check --to 0.1.4  # what it will do and what would stop it
loams upgrade --to 0.1.4        # snapshot, migrate, restart, verify
loams upgrade rollback          # back to the snapshot
```

Snapshots go to the `upgrade-snapshots` volume, or to `LOAMS_UPGRADE_SNAPSHOT_DIR`
on this host. Do not upgrade by editing `LOAMS_VERSION` and running `docker compose
up`. The [upgrade guide](../../docs/release/upgrades.md) has the steps, rollback and
every error code.

An upgrade keeps a stack on the store it runs on. A stack from 0.1.0 or
earlier runs PD and TiKV, which the light default leaves out: before
upgrading it, add `COMPOSE_PROFILES=tikv` to its `.env`. Without it the new
compose file starts the embedded store, with an empty catalog, beside its
data (which stays in its volumes, unread). `loams upgrade`
upgrades a stack with the `tikv` profile; one on the embedded stores is
refused for now (`stack_unrecognised`), because `loams migrate` cannot open
the embedded metastore while the engine runs. Upgrade such a stack by hand:
back up the volumes, `docker compose stop`, set `LOAMS_VERSION`, and
`docker compose up -d` (`migrate` runs before the engine, and the engine's
startup gate refuses data with a migration still pending).

## Known gaps in 0.1.4

- The default stack is one node on one disk: the embedded metastore and the
  bucket are local folders in volumes, with no replica. Back up the volumes;
  use the `tikv` profile, or an `s3://` bucket, for more.
- The MySQL and Postgres wire listeners of the engine are loopback only and
  are not forwarded over the tailnet.
- The preview profiles (`connectors`, `authz`, `browser`, `kafka`) are off
  by default and have not been through the upgrade gate; turn them on in a
  stack you can rebuild. The release publishes three images (`loams`,
  `loams-fabric`, `loams-agentd`).
- `loams-transfer.exe`, the transfer sidecar in Loams Desktop for Windows, is not
  signed by SignPath yet (D2449). Abandoned transfers are not garbage-collected
  yet (Q1513).
- The cluster CA and `loams ca` are behind the off-by-default `transport`
  feature, in no release image, and no cluster traffic uses them yet.
- The `kafka` profile's pinned Iggy image predates the fork's faster Kafka
  consume path (ostrium-labs/iggy#28).
