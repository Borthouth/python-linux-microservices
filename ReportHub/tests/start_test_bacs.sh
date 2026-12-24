#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.test.yml"
BACS_TEST_DIR="${BACS_TEST_DIR:-$HOME/.local/share/reporthub/bacs-imports}"
export BACS_TEST_DIR

if [ "$#" -lt 1 ]; then
    echo "Usage: bash start_test_bacs.sh {start|stop|reload --confirm-reload}" >&2
    exit 2
fi

if ! docker info >/dev/null 2>&1; then
    echo "Docker is unavailable; BACS fixture state cannot be checked." >&2
    exit 1
fi

case "$1" in
    stop)
        [ "$#" -eq 1 ] || exit 2
        if docker inspect reporthub-bacs-import-lock >/dev/null 2>&1; then
            echo "BACS import is in progress or requires inspection; not stopping the fixture." >&2
            exit 1
        fi
        if docker inspect reporthub-bacs-mysql-test >/dev/null 2>&1; then
            docker compose -f "$COMPOSE_FILE" stop bacs-mysql-test
        fi
        exit 0
        ;;
    start) [ "$#" -eq 1 ] || exit 2 ;;
    reload)
        if [ "$#" -ne 2 ] || [ "$2" != "--confirm-reload" ]; then
            echo "Reload deletes BACS changes. Supply --confirm-reload explicitly." >&2
            exit 2
        fi
        ;;
    *) echo "Usage: bash start_test_bacs.sh {start|stop|reload --confirm-reload}" >&2; exit 2 ;;
esac

if docker inspect reporthub-bacs-import-lock >/dev/null 2>&1; then
    echo "BACS import is in progress or requires inspection; not starting the fixture." >&2
    exit 1
fi

if ! docker volume inspect reporthub_bacs_mysql_data >/dev/null 2>&1; then
    if [ -e "$BACS_TEST_DIR/mysql-root-password" ] || [ -e "$BACS_TEST_DIR/mysql-reader-password" ]; then
        echo "BACS credentials exist but the data volume is missing; investigate before starting." >&2
        exit 1
    fi
    if [ "$1" = reload ]; then
        echo "BACS fixture has not been initialized; it cannot be reloaded." >&2
        exit 1
    fi
    echo "BACS fixture has not been initialized; skipping it."
    exit 0
fi

if [ ! -f "$BACS_TEST_DIR/mysql-root-password" ] || [ ! -f "$BACS_TEST_DIR/mysql-reader-password" ]; then
    echo "BACS data exists but its private credentials are missing; restore them before starting." >&2
    exit 1
fi

if ! docker create --name reporthub-bacs-import-lock --network none mysql:8.4.11 true >/dev/null; then
    echo "Could not acquire the BACS fixture lock." >&2
    exit 1
fi
trap 'docker rm reporthub-bacs-import-lock >/dev/null' EXIT

if ! docker run --rm --network none \
    --mount source=reporthub_bacs_mysql_data,target=/data,readonly \
    --entrypoint /bin/sh mysql:8.4.11 \
    -c 'test -f /data/.reporthub-bacs-import-complete'; then
    echo "BACS import is incomplete or unverified; it will not be re-imported automatically." >&2
    exit 1
fi

if [ "$1" = reload ]; then
    if [ ! -f "$BACS_TEST_DIR/bacsactive.sql.gz" ] || [ ! -f "$BACS_TEST_DIR/bacsactive.sql.gz.sha256" ]; then
        echo "The original BACS dump or its checksum is missing; reload refused." >&2
        exit 1
    fi
    if ! (cd "$BACS_TEST_DIR" && sha256sum -c --status bacsactive.sql.gz.sha256); then
        echo "The BACS dump does not match its saved checksum; reload refused." >&2
        exit 1
    fi
    if ! running_containers="$(docker ps --format '{{.Names}}')"; then
        echo "Could not inspect running services; BACS reload refused." >&2
        exit 1
    fi
    if grep -Eq '^(reporthub-app|reporthub_celery_.*)$' <<< "$running_containers"; then
        echo "Stop ReportHub and its workers safely before reloading BACS." >&2
        exit 1
    fi
    if ! docker inspect --format '{{.State.Running}}' reporthub-bacs-mysql-test | grep -qx true; then
        echo "Start the BACS fixture before reloading it." >&2
        exit 1
    fi
    docker update --restart=no reporthub-bacs-mysql-test >/dev/null
    docker network disconnect reporthub_shared_network reporthub-bacs-mysql-test
    docker exec reporthub-bacs-mysql-test rm /var/lib/mysql/.reporthub-bacs-import-complete
    docker exec reporthub-bacs-mysql-test sh -c \
        'export MYSQL_PWD="$(cat /run/secrets/bacs-mysql-root-password)"; exec mysql --binary-mode -h 127.0.0.1 -u root -e "DROP DATABASE IF EXISTS \`bacsactive\`"'
    umask 077
    if ! gzip -dc "$BACS_TEST_DIR/bacsactive.sql.gz" 2> "$BACS_TEST_DIR/import-gzip-error.log" |
        docker exec -i reporthub-bacs-mysql-test sh -c \
            'export MYSQL_PWD="$(cat /run/secrets/bacs-mysql-root-password)"; exec mysql --binary-mode -h 127.0.0.1 -u root' \
            > "$BACS_TEST_DIR/import-output.log" 2> "$BACS_TEST_DIR/import-error.log"; then
        echo "BACS reload failed; the fixture remains isolated and unverified. Inspect its private logs." >&2
        exit 1
    fi
    count="$(docker exec -i reporthub-bacs-mysql-test sh -c \
        'IFS= read -r MYSQL_PWD; export MYSQL_PWD; exec mysql -h 127.0.0.1 -u reporthub_bacs -N -B -e "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE()" bacsactive' \
        < "$BACS_TEST_DIR/mysql-reader-password")"
    if ! [[ "$count" =~ ^[0-9]+$ ]] || [ "$count" -eq 0 ]; then
        echo "BACS reload could not verify tables with the read-only account; fixture remains isolated." >&2
        exit 1
    fi
    docker exec reporthub-bacs-mysql-test touch /var/lib/mysql/.reporthub-bacs-import-complete
    docker network connect reporthub_shared_network reporthub-bacs-mysql-test
    docker update --restart=unless-stopped reporthub-bacs-mysql-test >/dev/null
    echo "BACS reloaded from the original dump; $count tables are visible."
    exit 0
fi

docker compose -f "$COMPOSE_FILE" up -d --no-deps bacs-mysql-test
ready=false
for ((attempt = 1; attempt <= 90; attempt++)); do
    if docker exec reporthub-bacs-mysql-test sh -c \
        'export MYSQL_PWD="$(cat /run/secrets/bacs-mysql-root-password)"; exec mysqladmin ping -h 127.0.0.1 -u root --silent' \
        >/dev/null 2>&1; then
        ready=true
        break
    fi
    sleep 2
done
if [ "$ready" != true ]; then
    echo "BACS MySQL did not become ready; inspect its container before retrying." >&2
    exit 1
fi
echo "BACS MySQL is ready at bacs-mysql-test:3306 on the ReportHub network."
