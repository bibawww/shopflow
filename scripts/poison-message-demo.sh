#!/bin/bash
# Sends a malformed message to orders.events. Consumers cannot decode it -> it is moved to orders.events.DLT
# instead of blocking the partition.
echo 'this is not json' | docker exec -i kafka-1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-1:29092 --topic orders.events --property parse.key=false
sleep 3
echo "Messages in orders.events.DLT:"
docker exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:29092 \
  --topic orders.events.DLT --from-beginning --timeout-ms 5000 2>/dev/null
