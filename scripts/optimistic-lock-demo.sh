#!/bin/bash
# Two admins read version N of a product and both try to save. The second one gets 409.
SKU=${1:-SKU-HEADSET}
V=$(curl -s localhost:8082/api/products/$SKU | python3 -c 'import sys,json;print(json.load(sys.stdin)["version"])')
echo "Both admins read version $V"
echo "Admin A sets stock=100:"; curl -s -X PUT localhost:8082/api/products/$SKU/stock -H 'Content-Type: application/json' -d "{\"stock\":100,\"expectedVersion\":$V}"; echo
echo "Admin B sets stock=70 with the same (now stale) version:"; curl -s -w ' HTTP %{http_code}' -X PUT localhost:8082/api/products/$SKU/stock -H 'Content-Type: application/json' -d "{\"stock\":70,\"expectedVersion\":$V}"; echo
