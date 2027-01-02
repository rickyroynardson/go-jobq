#!/usr/bin/env bash
# Disposable local credentials. Never reuse this CA outside the demo.
set -euo pipefail
umask 077
dir=${1:-.jobq-certs}
mkdir -- "$dir"
cd -- "$dir"

openssl req -x509 -newkey ed25519 -nodes -days 7 -subj '/CN=jobq demo CA' \
    -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign' \
    -keyout ca.key -out ca.pem

issue() {
    local name=$1 usage=$2 san=$3
    openssl req -new -newkey ed25519 -nodes -subj "/CN=$name" -keyout "$name.key" -out "$name.csr"
    openssl x509 -req -in "$name.csr" -CA ca.pem -CAkey ca.key -days 7 -out "$name.pem" \
        -extfile <(printf 'basicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=%s\nsubjectAltName=%s\n' "$usage" "$san")
    rm "$name.csr"
}
issue server serverAuth DNS:localhost,IP:127.0.0.1
for role in producer worker admin; do
    issue "$role" clientAuth "URI:urn:jobq:$role"
done
rm ca.key
