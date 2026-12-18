#!/bin/bash
# 20 customers try to buy the same product at the same time. Stock = 5.
# Expected: exactly 5 CONFIRMED, 15 REJECTED, stock = 0, never negative (no overselling).
SKU=${1:-SKU-LIMITED}
echo "Stock before: $(curl -s localhost:8082/api/products/$SKU)"
for i in $(seq 1 20); do
  curl -s -o /dev/null -X POST localhost:8081/api/orders -H 'Content-Type: application/json' \
       -d "{\"customerId\":\"rush-$i\",\"items\":[{\"sku\":\"$SKU\",\"quantity\":1}]}" &
done
wait
sleep 3
echo "Stock after:  $(curl -s localhost:8082/api/products/$SKU)"
echo "Orders by status:"
curl -s localhost:8081/api/orders/stats; echo
