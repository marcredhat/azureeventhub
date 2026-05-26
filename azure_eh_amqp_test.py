#!/usr/bin/env python3
"""
Test Azure Event Hubs via AMQP 1.0 using azure-eventhub SDK + OAuth2 (Service Principal).

Round-trip: produce 3 events, then consume them back.

Configuration (set in shell or .env):
  EH_NAMESPACE_FQDN   e.g. mynamespace.servicebus.windows.net
  EH_NAME             e.g. myhub
  EH_CONSUMER_GROUP   default: $Default
  EH_CREDS_FILE       default: ./creds   (JSON: appId, password, tenant)

SP roles required on the Event Hub:
  - Azure Event Hubs Data Sender
  - Azure Event Hubs Data Receiver
"""
import json
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from azure.eventhub import EventHubProducerClient, EventHubConsumerClient, EventData
from azure.identity import ClientSecretCredential

NAMESPACE_FQDN = os.environ.get("EH_NAMESPACE_FQDN", "REPLACE.servicebus.windows.net")
EVENTHUB_NAME = os.environ.get("EH_NAME", "REPLACE-hub")
CONSUMER_GROUP = os.environ.get("EH_CONSUMER_GROUP", "$Default")
CREDS_FILE = os.environ.get("EH_CREDS_FILE", "creds")

creds = json.loads(Path(CREDS_FILE).read_text())
credential = ClientSecretCredential(
    tenant_id=creds["tenant"],
    client_id=creds["appId"],
    client_secret=creds["password"],
)

START_TS = datetime.now(timezone.utc) - timedelta(seconds=5)

# --- PRODUCE -----------------------------------------------------------------
producer = EventHubProducerClient(
    fully_qualified_namespace=NAMESPACE_FQDN,
    eventhub_name=EVENTHUB_NAME,
    credential=credential,
)
SENT = []
with producer:
    batch = producer.create_batch()
    for i in range(3):
        payload = {"idx": i, "ts": time.time(), "msg": f"hello-amqp-{i}"}
        batch.add(EventData(json.dumps(payload)))
        SENT.append(payload)
    producer.send_batch(batch)
    print(f"[send] dispatched {len(SENT)} events via AMQP to {EVENTHUB_NAME}")

# --- CONSUME -----------------------------------------------------------------
consumer = EventHubConsumerClient(
    fully_qualified_namespace=NAMESPACE_FQDN,
    eventhub_name=EVENTHUB_NAME,
    consumer_group=CONSUMER_GROUP,
    credential=credential,
)
received = []
DEADLINE = time.time() + 20


def on_event(partition_context, event):
    if event is None:
        return
    received.append(event)
    print(
        f"[recv] partition={partition_context.partition_id} offset={event.offset} "
        f"seq={event.sequence_number} body={event.body_as_str()[:200]}"
    )
    partition_context.update_checkpoint(event)
    if len(received) >= len(SENT) or time.time() > DEADLINE:
        consumer.close()


with consumer:
    consumer.receive(
        on_event=on_event,
        starting_position=START_TS,
        max_wait_time=15,
    )

print(f"[done] sent={len(SENT)} received={len(received)}")
