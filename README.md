# Azure Event Hubs — AMQP & Kafka test scripts

Three small scripts to validate Azure Event Hubs ingestion from two angles:

| Script | Protocol | Target | Auth |
|---|---|---|---|
| `apigenie_eh_consume.py` | Kafka SASL/PLAIN | apigenie mock | SAS connection string (public mock creds) |
| `azure_eh_amqp_test.py` | AMQP 1.0 | Real Azure hub | OAuth2 Service Principal |
| `azure_eh_amqp_read.py` | AMQP 1.0 | Real Azure hub | OAuth2 Service Principal |

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Mock test (apigenie)

No setup required. Uses the public mock listener documented at
<https://github.com/roarinpenguin/apigenie>.

```bash
python apigenie_eh_consume.py 5
```

Expected output: see `samples/apigenie_output.txt`.

## Real Azure hub test (AMQP + OAuth2)

### 1. Create resources

```bash
export RG=my-resource-group
export NS=my-namespace
export HUB=my-hub

az group create -n "$RG" -l francecentral
az eventhubs namespace create -g "$RG" -n "$NS" --sku Basic
az eventhubs eventhub create -g "$RG" --namespace-name "$NS" -n "$HUB" \
  --partition-count 2 --retention-time 1
```

> **Basic tier** only supports the built-in `$Default` consumer group.
> Use `--sku Standard` if you need custom consumer groups.

### 2. Create Service Principal + assign roles

```bash
SUB=$(az account show --query id -o tsv)
SCOPE="/subscriptions/$SUB/resourceGroups/$RG/providers/Microsoft.EventHub/namespaces/$NS/eventhubs/$HUB"

az ad sp create-for-rbac \
  --name "dataplane-eh-oauth" \
  --role "Azure Event Hubs Data Receiver" \
  --scopes "$SCOPE" \
  > creds

# Add Sender role for the producer test
SP_ID=$(jq -r .appId creds)
az role assignment create \
  --assignee "$SP_ID" \
  --role "Azure Event Hubs Data Sender" \
  --scope "$SCOPE"

chmod 600 creds
```

`creds` is a JSON file with `appId`, `password`, `tenant` — see `creds.example.json`.

### 3. Configure & run

```bash
cp .env.example .env
# edit .env with EH_NAMESPACE_FQDN and EH_NAME
export $(grep -v '^#' .env | xargs)

# Round-trip (send + receive)
python azure_eh_amqp_test.py

# Read-only from start of stream
python azure_eh_amqp_read.py 20

# Read 50 events from a custom consumer group (Standard tier only)
python azure_eh_amqp_read.py 50 dataplane-k
```

Expected outputs: see `samples/`.

## Security

- **Never commit `creds`.** Listed in `.gitignore`.
- For long-term storage, use macOS Keychain / Azure Key Vault / a managed identity instead of a JSON file on disk.
- Rotate the SP secret with `az ad sp credential reset --id <appId>`.

## Notes

- AMQP test creates a 5-second timestamp cutoff before sending so the consumer reliably picks up just-sent events.
- RBAC propagation can take 30-60 seconds after first assignment.
- `azure-identity` upgrades `msal` past the pin in `azure-cli-core`; harmless for normal `az` use.
