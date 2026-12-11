#!/bin/sh
# Executed inside the running static container, without network access except loopback.
set -eu
: "${EXPECTED_API_BASE_URL:?Expected API origin is required}"
test "$(id -u)" != 0
attempt=0
until wget -q -T 1 -O /tmp/frontend-health http://127.0.0.1:8080/healthz; do
    attempt=$((attempt + 1))
    test "$attempt" -lt 20
    sleep 1
done
test "$(cat /tmp/frontend-health)" = ok
wget -q -O /tmp/frontend-index http://127.0.0.1:8080/
grep -q 'id="root"' /tmp/frontend-index
wget -q -O /tmp/frontend-proof http://127.0.0.1:8080/proof
cmp /tmp/frontend-index /tmp/frontend-proof
wget -q -O /tmp/frontend-pb http://127.0.0.1:8080/price-bulletin
cmp /tmp/frontend-index /tmp/frontend-pb
wget -q -O /tmp/frontend-so http://127.0.0.1:8080/seasonal-outlook
cmp /tmp/frontend-index /tmp/frontend-so
grep -oE '"/assets/[^" ]+"' /tmp/frontend-index | tr -d '"' > /tmp/frontend-assets
test -s /tmp/frontend-assets
while IFS= read -r asset; do
    wget -q -O /tmp/frontend-asset "http://127.0.0.1:8080$asset"
    test -s /tmp/frontend-asset
done < /tmp/frontend-assets
grep -Fq -- "$EXPECTED_API_BASE_URL" /usr/share/nginx/html/assets/*.js
if grep -Fq 'http://127.0.0.1:8000' /usr/share/nginx/html/assets/*.js; then
    echo 'Unexpected development API origin in production bundle' >&2
    exit 1
fi
for path in /assets/missing.js /.env /api/v1/health; do
    if wget -q -O /tmp/frontend-unexpected "http://127.0.0.1:8080$path"; then
        echo "Unexpected successful response for $path" >&2
        exit 1
    fi
done
echo '{"status":"passed","checks":["nonroot","port8080","health","index","spa-route","assets","api-origin","missing-asset","no-dotfiles","no-api-fallback"]}'
