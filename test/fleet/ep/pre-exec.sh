#!/bin/bash
# Run by the htcondor/execute image before HTCondor starts. The machine's
# network has no way out but the NAT router, whose route the ep-route
# container sets; wait for it, so that HTCondor's first contacts succeed.
for _ in $(seq 60); do
    if timeout 2 bash -c '</dev/tcp/cm.fleet.test/9618' 2>/dev/null; then
        exit 0
    fi
    sleep 1
done
echo "pre-exec: cm.fleet.test:9618 unreachable after 60s" >&2
exit 1
