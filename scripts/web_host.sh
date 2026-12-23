#!/usr/bin/env bash
# Run the public websites on the server, next to the frshty instances. Run it
# where `docker` reaches the server: on the server, or on the operator machine
# with DOCKER_HOST=ssh://root@<server>. AWS_PROFILE must read the account that
# holds the ECS task definitions, the SSM parameters, the S3 buckets and ECR.
#
#   scripts/web_host.sh env
#   scripts/web_host.sh static
#   scripts/web_host.sh up
#   scripts/web_host.sh restore helios.dump
#   scripts/web_host.sh sites
#
# env    writes helios-db.env, helios.env and callagent.env into
#        WEB_SECRETS_DIR (default ~/.frshty-web) from the ECS task definitions
#        and their SSM parameters. helios-db.env keeps its password once made.
# static copies the S3 buckets of the static sites into volume
#        frshty-web-static, one directory per hostname.
# up     logs in to ECR and runs deploy/web/compose.yml: helios with its
#        Postgres, callagent and the vendorledger signup receiver, each on
#        127.0.0.1 of the server.
#        A new helios-db volume starts empty: run restore before the
#        hostnames point to the server.
# restore replaces the helios database with a pg_dump -Fc file, such as a
#        dump of the AWS RDS helios-db, and restarts helios.
# sites  writes deploy/web/sites.caddy into volume frshty-web-sites and
#        reloads Caddy, which `server_host.sh front` runs. Caddy then gets a
#        certificate for each hostname, so run it after the hostnames point to
#        the server.
set -euo pipefail

REPO=$(cd "$(dirname "$0")/.." && pwd)
export WEB_SECRETS_DIR=${WEB_SECRETS_DIR:-$HOME/.frshty-web}
REGION=us-east-1
ECR=078942866800.dkr.ecr.$REGION.amazonaws.com
STATIC_BUCKETS="danialjaffry.com=danialjaffry.com
leadracealert.com=leadrace-www-078942866800
vendorledger.leadracealert.com=leadrace-vendorledger-078942866800"

task_env() {
    local family=$1 container=$2
    aws ecs describe-task-definition --region "$REGION" --task-definition "$family" --output json \
        | python3 -c '
import json, subprocess, sys
region, container = sys.argv[1], sys.argv[2]
defs = json.load(sys.stdin)["taskDefinition"]["containerDefinitions"]
c = next(d for d in defs if d["name"] == container)
pairs = [(e["name"], e["value"]) for e in c.get("environment", [])]
for s in c.get("secrets", []):
    value = subprocess.run(["aws", "ssm", "get-parameter", "--region", region, "--with-decryption",
                            "--name", s["valueFrom"].split(":parameter", 1)[1], "--query", "Parameter.Value",
                            "--output", "text"], capture_output=True, text=True, check=True).stdout.rstrip("\n")
    pairs.append((s["name"], value))
for name, value in pairs:
    if "\x27" in value or "\n" in value:
        sys.exit(f"{name}: value holds a quote or a newline")
    print(f"{name}=\x27{value}\x27")
' "$REGION" "$container"
}

env_files() {
    mkdir -p "$WEB_SECRETS_DIR"
    chmod 700 "$WEB_SECRETS_DIR"
    umask 077
    if [[ ! -s $WEB_SECRETS_DIR/helios-db.env ]]; then
        printf "POSTGRES_USER=helios\nPOSTGRES_DB=helios\nPOSTGRES_PASSWORD='%s'\n" \
            "$(python3 -c 'import secrets; print(secrets.token_hex(24))')" > "$WEB_SECRETS_DIR/helios-db.env"
    fi
    local password
    password=$(sed -n "s/^POSTGRES_PASSWORD='\(.*\)'$/\1/p" "$WEB_SECRETS_DIR/helios-db.env")
    [[ -n $password ]] || { echo "env: helios-db.env has no POSTGRES_PASSWORD" >&2; exit 1; }
    task_env helios web | grep -v -e '^DATABASE_URL=' -e '^PGSSL=' > "$WEB_SECRETS_DIR/helios.env.new"
    printf "DATABASE_URL='postgres://helios:%s@helios-db:5432/helios'\nPGSSL='disable'\n" "$password" \
        >> "$WEB_SECRETS_DIR/helios.env.new"
    mv "$WEB_SECRETS_DIR/helios.env.new" "$WEB_SECRETS_DIR/helios.env"
    task_env callagent callagent > "$WEB_SECRETS_DIR/callagent.env.new"
    mv "$WEB_SECRETS_DIR/callagent.env.new" "$WEB_SECRETS_DIR/callagent.env"
    ls -l "$WEB_SECRETS_DIR"
}

static() {
    local stage host bucket
    stage=$(mktemp -d)
    while IFS='=' read -r host bucket; do
        aws s3 sync --only-show-errors --delete "s3://$bucket" "$stage/$host"
    done <<< "$STATIC_BUCKETS"
    chmod -R a+rX "$stage"
    tar -c -C "$stage" . | docker run --rm -i -v frshty-web-static:/srv/static alpine:3 \
        sh -c 'set -e; rm -rf /srv/static/.next; mkdir /srv/static/.next; tar -x -C /srv/static/.next
            for d in /srv/static/.next/*; do rm -rf "/srv/static/${d##*/}"; mv "$d" /srv/static/; done
            rmdir /srv/static/.next; find /srv/static -type f | sort'
    rm -rf "$stage"
}

up() {
    aws ecr get-login-password --region "$REGION" | docker login --username AWS --password-stdin "$ECR"
    docker compose -f "$REPO/deploy/web/compose.yml" up -d --build --remove-orphans
    docker compose -f "$REPO/deploy/web/compose.yml" ps
}

restore() {
    local dump=${1:?usage: $0 restore <pg_dump -Fc file>}
    local compose=(docker compose -f "$REPO/deploy/web/compose.yml")
    [[ -s $dump ]] || { echo "restore: $dump is empty or missing" >&2; exit 1; }
    "${compose[@]}" stop helios
    "${compose[@]}" exec -T helios-db sh -ec \
        'dropdb -U helios --force --maintenance-db postgres helios; createdb -U helios -O helios helios'
    "${compose[@]}" exec -T helios-db pg_restore -U helios -d helios --no-owner --no-privileges --role helios --exit-on-error < "$dump"
    "${compose[@]}" start helios
    "${compose[@]}" exec -T helios-db psql -U helios -d helios -Atc \
        "select relname, n_live_tup from pg_stat_user_tables order by 1"
}

sites() {
    docker run --rm -i -v frshty-web-sites:/sites alpine:3 sh -c 'cat > /sites/web.caddy' < "$REPO/deploy/web/sites.caddy"
    docker exec caddy caddy reload --config /etc/caddy/Caddyfile --adapter caddyfile
}

case ${1:-} in
    env) env_files ;;
    static) static ;;
    up) up ;;
    restore) restore "${2:-}" ;;
    sites) sites ;;
    *) echo "usage: $0 env|static|up|restore <dump>|sites" >&2; exit 2 ;;
esac
