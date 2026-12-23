#!/usr/bin/env bash
set -euo pipefail

image="$1"
container=umamoe-community-stats-beta
network=umamoe-services
backend_env=/opt/umamoe-backend/beta.env
label=moe.uma.service=community-reports-beta

[[ "$image" =~ ^umamoe-statistics-generator:[a-f0-9]{40}$ ]]
if [[ $(grep -c '^DATABASE_URL=.' "$backend_env") != 1 ]]; then
    echo "Missing or ambiguous beta database configuration." >&2
    exit 1
fi

previous=$(docker ps -aq --filter "name=^/${container}$" --filter "label=$label")
candidate=$(docker run -d --name "$container-${image: -12}" \
    --label "$label" --network "$network" --add-host host.docker.internal:host-gateway \
    --read-only --cap-drop=ALL \
    --security-opt=no-new-privileges --user 65534:65534 \
    --log-opt max-size=5m --log-opt max-file=2 \
    --env-file <(grep '^DATABASE_URL=' "$backend_env") \
    --entrypoint /usr/local/bin/umamoe-community-stats "$image" --reports-only)

# A running worker can still be retrying a failed transaction.
trap 'docker rm -f "$candidate" >/dev/null' EXIT
for attempt in {1..155}; do
    if docker logs "$candidate" 2>&1 | grep -q '^Updated community benchmark, log score and CM score snapshots'; then
        if [[ -n "$previous" ]]; then
            docker stop --time 30 "$previous" >/dev/null
            docker rm "$previous" >/dev/null
        fi

        docker rename "$candidate" "$container"
        docker update --restart unless-stopped "$candidate" >/dev/null
        trap - EXIT
        echo "Beta community reports refreshed."
        exit 0
    fi

    if [[ $(docker inspect -f '{{.State.Running}}' "$candidate") != true ]] ||
        docker logs "$candidate" 2>&1 | grep -q '^Community statistics refresh failed'; then
        docker logs --tail=20 "$candidate" 2>&1 | sed -E 's#postgres(ql)?://[^[:space:]]+#<redacted>#g' >&2 || true
        echo "The beta worker could not refresh reports. Check schema and database access." >&2
        exit 1
    fi

    sleep 2
done

echo "The beta worker did not commit a refresh within five minutes." >&2
exit 1
