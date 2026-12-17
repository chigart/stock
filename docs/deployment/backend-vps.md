# Deploying the API backend to the VPS

This procedure builds the API image from the local repository, transfers it to
the VPS, and recreates only the API container. It does not update Gold data,
the database, or the frontend. Keep the API image tag and Gold release changes
separate.

The production VPS Compose configuration is maintained outside this repository.
The commands below assume:

- The local checkout contains the backend revision compatible with the
  deployed frontend.
- The VPS deployment directory is `/opt/stock-simulator`.
- The VPS Compose files are `compose/databases.yml`, `compose/api.yml`, and
  `compose/caddy.yml`, in that order.
- The API image is a local Docker image, not one available from a registry.
- `secrets/databases.env` defines `API_IMAGE`, which selects the API image, and
  `API_GOLD_DIR`, which selects the Gold data release.

Do not copy `.env` or `secrets/databases.env` as part of the image deployment.
The API image contains application code; its environment and Gold data mount
remain configured on the VPS.

## 1. Build and transfer the image from the local repository

Run this from the repository root. Choose a new unique tag for each deployment.
The API Dockerfile uses the repository root as its build context.

```bash
cd /path/to/stock
VPS=deploy@your-vps-address
IMAGE_TAG=api-$(date -u +%Y%m%dT%H%M%SZ)
IMAGE="stock-simulator-api:$IMAGE_TAG"
ARCHIVE="/tmp/stock-simulator-api-$IMAGE_TAG.tar"

docker build -t "$IMAGE" -f infrastructure/api/Dockerfile .
docker image inspect "$IMAGE" --format '{{.Os}}/{{.Architecture}}'
docker save -o "$ARCHIVE" "$IMAGE"
scp "$ARCHIVE" "$VPS:/tmp/"
printf 'Image tag: %s\nArchive: %s\n' "$IMAGE_TAG" "$ARCHIVE"
```

Replace `VPS` with the SSH destination for the deployment account. Check that
the local checkout is the intended backend revision before building. The
reported image architecture must be supported by the VPS.

## 2. Load the image and update the Compose image tag

SSH to the VPS. Set `IMAGE_TAG` to the exact tag printed in step 1, then load
the archive:

```bash
IMAGE_TAG=api-YYYYMMDDTHHMMSSZ
sudo docker load -i "/tmp/stock-simulator-api-$IMAGE_TAG.tar"
sudo docker image inspect "stock-simulator-api:$IMAGE_TAG" \
  --format '{{.Os}}/{{.Architecture}}'
```

Edit `/opt/stock-simulator/secrets/databases.env` and update its existing
`API_IMAGE` entry to the exact image tag printed in step 1, for example:

```dotenv
API_IMAGE=stock-simulator-api:api-20261217T080000Z
```

Use the tag you actually built, not the example timestamp. Set the literal
image name and tag in the environment file; do not assume the local shell's
`IMAGE_TAG` variable is available to Compose. Do not add a duplicate
`API_IMAGE` entry. Leave the existing `API_GOLD_DIR` value unchanged; it
selects the Gold data release and is independent of the API image.

## 3. Validate and recreate only the API

Run the Compose commands on the VPS from its deployment directory. Validation
must succeed before recreating the service:

```bash
cd /opt/stock-simulator
sudo docker compose --env-file secrets/databases.env \
  -f compose/databases.yml -f compose/api.yml -f compose/caddy.yml config --quiet &&
sudo docker compose --env-file secrets/databases.env \
  -f compose/databases.yml -f compose/api.yml -f compose/caddy.yml \
  up -d --no-deps --force-recreate api
```

`--no-deps` avoids recreating PostgreSQL or Caddy. Compose may warn that
monitoring containers are orphans because their services are defined in
another Compose file. Do not add `--remove-orphans` unless you intend to
remove those containers.

Verify the container and image:

```bash
sudo docker compose --env-file secrets/databases.env \
  -f compose/databases.yml -f compose/api.yml -f compose/caddy.yml ps api
sudo docker compose --env-file secrets/databases.env \
  -f compose/databases.yml -f compose/api.yml -f compose/caddy.yml images api
sudo docker compose --env-file secrets/databases.env \
  -f compose/databases.yml -f compose/api.yml -f compose/caddy.yml \
  logs --tail=100 api
```

After the API is healthy, retry the relevant authenticated API request or
refresh the frontend. For example, `/api/v1/sessions/quick-start-options`
should no longer treat `quick-start-options` as a UUID `session_id`. A
different error such as `no_supported_periods` means the backend route is now
being reached, but the selected Gold data does not cover a built-in period.

If Compose reports `No services to build`, that is expected for an image-only
API service. Load the locally built image as described above; do not use
`docker compose pull` unless the image is published to a registry accessible
from the VPS.

## 4. Roll back

Keep the previous API image on the VPS until the deployment is verified. To
roll back, restore the previous image tag in `compose/api.yml`, validate the
Compose configuration, and recreate only the API service with the commands in
step 3.
