#!/bin/bash
# Shows partitions, leader, replicas and ISR (in-sync replicas) of every topic,
# plus the KRaft (Raft) controller quorum status.
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:29092 --describe --topic orders.events
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:29092 --describe --topic inventory.events
echo; echo "KRaft quorum:"
docker exec kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka-1:29092 describe --status
