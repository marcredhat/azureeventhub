#!/usr/bin/env python3
"""
Consume from apigenie's mock Azure Event Hub (Kafka SASL/PLAIN).

apigenie publishes a public mock listener with documented credentials.
Reference: https://github.com/roarinpenguin/apigenie
"""
import sys
import json
from confluent_kafka import Consumer, KafkaException

BROKER = "apigenie.roarinpenguin.com:9094"  # SASL_PLAINTEXT (use :9093 for SASL_SSL)
TOPIC = "azure-platform-logs"
GROUP = "dataplane-k"

# Public mock credentials from apigenie README - not real Azure secrets.
SASL_USER = "$ConnectionString"
SASL_PASS = (
    "Endpoint=sb://apigenie.roarinpenguin.com/;"
    "SharedAccessKeyName=mock;"
    "SharedAccessKey=apigenie-eh-mock-2026;"
    "EntityPath=azure-platform-logs"
)

conf = {
    "bootstrap.servers": BROKER,
    "security.protocol": "SASL_PLAINTEXT",
    "sasl.mechanism": "PLAIN",
    "sasl.username": SASL_USER,
    "sasl.password": SASL_PASS,
    "group.id": GROUP,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "session.timeout.ms": 30000,
}

MAX_MSGS = int(sys.argv[1]) if len(sys.argv) > 1 else 5

consumer = Consumer(conf)
consumer.subscribe([TOPIC])
print(f"[*] Subscribed to {TOPIC!r} on {BROKER} as group {GROUP!r}")

received = 0
try:
    while received < MAX_MSGS:
        msg = consumer.poll(timeout=10.0)
        if msg is None:
            print("[.] poll timeout - no message")
            continue
        if msg.error():
            raise KafkaException(msg.error())
        received += 1
        key = msg.key().decode() if msg.key() else None
        try:
            val = json.loads(msg.value())
            val_repr = json.dumps(val)[:300]
        except Exception:
            val_repr = msg.value()[:300]
        print(f"[{received}] partition={msg.partition()} offset={msg.offset()} key={key} value={val_repr}")
finally:
    consumer.close()
    print(f"[*] Done. Received {received} messages.")
