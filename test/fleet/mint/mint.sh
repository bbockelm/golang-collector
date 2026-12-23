#!/bin/bash
# Makes this run's pool key and the tokens it signs, into the volumes the
# compose file gives each party: the key only to the CM, each token only to
# its holder. The key is new on every run and leaves no volume.
set -euo pipefail
umask 077

trust_domain=cm.fleet.test
head -c 64 /dev/urandom > /pool-key/fleet-cm

export _CONDOR_SEC_PASSWORD_DIRECTORY=/pool-key
export _CONDOR_TRUST_DOMAIN=$trust_domain

# The access point (FLEET_ACCESS_POINTS in 90-fleet-cm.conf).
condor_token_create -key fleet-cm -identity "ap1@$trust_domain" \
    -authz ADVERTISE_SCHEDD -authz READ > /ap-tokens/fleet-cm
# The machine: as htc-fleetd mints one (FLEETD_POOL_TOKEN_IDENTITY
# fleetd-{host}@..., FLEETD_POOL_TOKEN_AUTHZ default ADVERTISE_STARTD).
condor_token_create -key fleet-cm -identity "fleetd-ep1@$trust_domain" \
    -authz ADVERTISE_STARTD -lifetime 86400 > /ep-tokens/fleet-cm

echo "minted the pool key and 2 tokens"
