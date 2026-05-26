#!/usr/bin/env python3
"""
Standalone AMQP reader for a real Azure Event Hub via OAuth2 SP.

Reads from a consumer group (default: $Default) starting from the BEGINNING
of each partition's retained stream. Exits after N events or idle timeout.

Configuration (set in shell or .env):
  EH_NAMESPACE_FQDN   e.g. mynamespace.servicebus.windows.net
  EH_NAME             e.g. myhub
  EH_CREDS_FILE       default: ./creds   (JSON: appId, password, tenant)

Usage:
  python azure_eh_amqp_read.py [max_events] [consumer_group]
"""
import json
import os
import sys
import time
from pathlib import Path

from azure.eventhub import EventHubConsumerClient
from azure.identity import ClientSecretCredential

NAMESPACE_FQDN = os.environ.get("EH_NAMESPACE_FQDN", "REPLACE.servicebus.windows.net")
EVENTHUB_NAME = os.environ.get("EH_NAME", "REPLACE-hub")
CREDS_FILE = os.environ.get("EH_CREDS_FILE", "creds")

MAX_EVENTS = int(sys.argv[1]) if len(sys.argv) > 1 else 10
CONSUMER_GROUP = sys.argv[2] if len(sys.argv) > 2 else "$Default"
IDLE_TIMEOUT_S = 15

creds = json.loads(Path(CREDS_FILE).read_text())
credential = ClientSecretCredential(
    tenant_id=creds["tenant"],
    client_id=creds["appId"],
    client_secret=creds["password"],
)

consumer = EventHubConsumerClient(
    fully_qualified_namespace=NAMESPACE_FQDN,
    eventhub_name=EVENTHUB_NAME,
    consumer_group=CONSUMER_GROUP,
    credential=credential,
)

received = []
last_event_at = time.time()


def on_event(partition_context, event):
    global last_event_at
    if event is None:
        if time.time() - last_event_at > IDLE_TIMEOUT_S:
            print(f"[idle] no events for {IDLE_TIMEOUT_S}s - closing")
            consumer.close()
        return
    last_event_at = time.time()
    received.append(event)
    body = event.body_as_str(encoding="utf-8")
    print(
        f"[recv] partition={partition_context.partition_id} "
        f"offset={event.offset} seq={event.sequence_number} "
        f"enqueued={event.enqueued_time.isoformat()} "
        f"body={body[:200]}"
    )
    if len(received) >= MAX_EVENTS:
        print(f"[done] reached max_events={MAX_EVENTS} - closing")
        consumer.close()


print(
    f"[*] Reading from {NAMESPACE_FQDN}/{EVENTHUB_NAME} "
    f"consumer_group={CONSUMER_GROUP!r} from start of stream..."
)

with consumer:
    consumer.receive(
        on_event=on_event,
        starting_position="-1",
        max_wait_time=5,
    )

print(f"[summary] received={len(received)}")
