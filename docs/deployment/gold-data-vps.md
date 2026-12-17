# Updating Gold data on the VPS

This procedure publishes a complete, immutable local Gold export to the
production VPS and switches the API to use it. It updates the simulator's
Parquet data only; it does not transfer ClickHouse Core or Mart tables.

The examples assume:

- The local warehouse has already been updated and `data/gold/` is the Gold
  export root.
- SSH works with a configured host alias named `stock-vps`; substitute your
  own alias or `user@host`.
- `rsync` is installed on the local machine and VPS, and your SSH user can
  write to `/srv/stock-simulator/datasets/gold/`.
- The VPS deployment lives at `/opt/stock-simulator`, with the API Compose
  file at `compose/api.yml`. The Compose environment file is
  `secrets/databases.env`, which defines `API_GOLD_DIR` as the host-side Gold
  directory mounted into the API container. If your deployment uses other
  paths or environment files, use those consistently below.

## 1. Export and validate the local Gold data

From the repository root, export the game bars after the warehouse load has
completed. Then inspect the export; do not deploy if this reports missing or
invalid data.

```bash
python -m stock_market_platform historical gold --datasets game_daily_bars
python -m stock_market_platform simulator inspect --gold-dir data/gold
```

The exporter writes the datasets and their `manifest.json` under `data/gold/`.
Copy the whole directory, not just a Parquet file: the API uses the manifest
to discover datasets and verify their checksums.

## 2. Transfer into a new staging directory

Create a unique release name and stage the full export on the VPS. A staging
directory keeps an incomplete transfer separate from the live release. Do not
reuse a release name or overwrite an existing release.

```bash
VPS=stock-vps
GOLD_ROOT=/srv/stock-simulator/datasets/gold
RELEASE=gold-$(date -u +%Y%m%dT%H%M%SZ)
STAGING=.incoming-$RELEASE

ssh "$VPS" "test ! -e '$GOLD_ROOT/$RELEASE' &&
  test ! -e '$GOLD_ROOT/$STAGING' &&
  mkdir -p '$GOLD_ROOT/$STAGING'"
rsync -a --info=progress2 data/gold/ "$VPS:$GOLD_ROOT/$STAGING/"
```

Compare the manifest checksum on the local machine and VPS. The shell check
below fails if they differ:

```bash
LOCAL_MANIFEST_SHA=$(sha256sum data/gold/manifest.json | cut -d ' ' -f 1)
REMOTE_MANIFEST_SHA=$(ssh "$VPS" \
  "sha256sum '$GOLD_ROOT/$STAGING/manifest.json' | cut -d ' ' -f 1")
test "$LOCAL_MANIFEST_SHA" = "$REMOTE_MANIFEST_SHA" \
  && echo "Gold manifest checksums match"
```

Only after the checksum matches, publish the staged directory under its
release name. The rename is on the same filesystem and makes the complete
release available at once:

```bash
ssh "$VPS" "test ! -e '$GOLD_ROOT/$RELEASE' &&
  mv '$GOLD_ROOT/$STAGING' '$GOLD_ROOT/$RELEASE'"
printf 'Release to activate: %s\n' "$RELEASE"
```

Keep the printed release name for the next step. If a transfer is interrupted,
do not activate the partial directory; use a fresh release name for a retry.

## 3. Point the production API at the new release

SSH to the VPS and edit the Compose environment file. The deployment
configuration is maintained on the VPS, not in this repository:

```bash
ssh "$VPS"
cd /opt/stock-simulator
nano secrets/databases.env
```

Update the existing `API_GOLD_DIR` entry to point to the release directory
published in step 2. Replace `gold-YYYYMMDDTHHMMSSZ` with the printed release
name:

```dotenv
API_GOLD_DIR=/srv/stock-simulator/datasets/gold/gold-YYYYMMDDTHHMMSSZ
```

Do not add a duplicate `API_GOLD_DIR` entry. The value must be the release
directory itself (the directory containing `manifest.json`). Leave the
Compose mount target `/app/data/gold` read-only and leave `DATA_LAKE_ROOT` as
`/app/data/gold`; those are the path and setting used inside the API container.

Save the file, then validate the full production Compose configuration and
recreate only the API service. The production stack uses all three Compose
files in this order; `databases.yml` defines `postgres`, which the API depends
on. Docker socket access may require `sudo`; adding a user to the `docker`
group grants root-equivalent access.

```bash
cd /opt/stock-simulator
sudo docker compose --env-file secrets/databases.env \
  -f compose/databases.yml -f compose/api.yml -f compose/caddy.yml config --quiet
```

Only if validation succeeds, recreate the API service:

```bash
sudo docker compose --env-file secrets/databases.env \
  -f compose/databases.yml -f compose/api.yml -f compose/caddy.yml \
  up -d --force-recreate api
```

Only if the API recreation succeeds, verify its state and Gold data:

```bash
sudo docker compose --env-file secrets/databases.env \
  -f compose/databases.yml -f compose/api.yml -f compose/caddy.yml ps api
sudo docker compose --env-file secrets/databases.env \
  -f compose/databases.yml -f compose/api.yml -f compose/caddy.yml \
  exec -T api \
  python -m stock_market_platform simulator inspect --gold-dir /app/data/gold
```

`ps api` shows the API container state. The inspection command verifies the
mounted Gold data. A non-fatal orphan warning from `up` does not mean the API
recreation failed.

Compose may warn that monitoring containers are orphans because their services
are not in these three files. This warning does not by itself mean the API
update failed. Do not add `--remove-orphans` unless you intend to remove those
containers.

If Compose validation or the inspection command fails, do not treat the
release as deployed. Correct the configuration or restore the previous
release path, validate again, and recreate the API. Also check the API's
readiness and verify `GET /api/v1/datasets/inspect` using an authenticated
request.

## 4. Roll back or clean up

To roll back, set `API_GOLD_DIR` in `secrets/databases.env` to a previously
deployed release, leave `DATA_LAKE_ROOT` as `/app/data/gold`, validate the
Compose configuration, and recreate the API service using the commands above.
Keep previous release directories until the new release has been verified and
is backed up. Remove abandoned staging directories only after confirming they
are not in use.

## Session behavior

Gold releases are immutable, and each simulation session pins the Gold
manifest checksum. Activating a release with a different manifest makes
sessions pinned to the previous manifest unavailable while that release is
active. Schedule updates around active simulations and create new sessions
after deployment. Rolling back to a release restores the manifest used by
sessions pinned to that release, but sessions created against the newer
manifest will not match.
