# Azure Event Hubs — AAD (OAUTHBEARER / AMQP) test pipeline

End-to-end scripts to (1) configure an existing Azure AD application as an
Event Hubs data-plane client, (2) emit a Kafka SASL/OAUTHBEARER connection
string, and (3) smoke-test both Kafka and AMQP surfaces.

## Files

| File | Purpose |
|---|---|
| `setup_eh_oauthbearer.sh` | Mints a client secret on `$APP_NAME`, grants `Azure Event Hubs Data Owner` on the hub, writes `client.properties` + `eh_oauth.env` + `connection_string.txt`. Pass `--print-connection-string` to also echo the one-liner. |
| `test_eh_oauth.py` | Kafka producer + consumer over SASL/OAUTHBEARER on port 9093. Requires **Standard / Premium / Dedicated** namespace SKU. |
| `test_eh_oauth_amqp.py` | Native AMQP producer + consumer over AAD on port 5671. Works on **Basic** SKU. |
| `requirements.txt` | Pinned Python deps. |
| `.env.example`, `creds.example.json` | Templates with placeholder values. |

## Required environment for setup

```bash
export RG=<resource-group>
export NS=<eventhub-namespace>
export HUB=<eventhub-name>
export APP_NAME=<aad-app-display-name>
```

## Quick start

```bash
# 1. configure the AAD app + RBAC + emit secrets and connection string
./setup_eh_oauthbearer.sh --print-connection-string

# 2a. Kafka test (Standard SKU and above)
python3 test_eh_oauth.py \
  --topic "$HUB" --count 5 --consume \
  --conn-str "$(cat connection_string.txt)"

# 2b. AMQP test (works on any SKU, including Basic)
source eh_oauth.env
python3 test_eh_oauth_amqp.py \
  --namespace     "$NS" \
  --hub           "$HUB" \
  --tenant-id     "$TENANT_ID" \
  --client-id     "$CLIENT_ID" \
  --client-secret "$CLIENT_SECRET" \
  --count 5 --consume
```

## SKU note

The Kafka head on `:9093` is only available on **Standard, Premium, and Dedicated**
namespaces. On a Basic namespace you'll get:

```
SASL authentication error: Kafka protocol is supported for Standard,
Premium and Dedicated SKU only. Namespace: <ns>.
```

In that case use the AMQP test (`test_eh_oauth_amqp.py`) — same credentials,
no SKU change required.

To upgrade:

```bash
az eventhubs namespace update -g "$RG" -n "$NS" --sku Standard
```

## Connection-string shape (one line)

```
bootstrap.servers=<NS>.servicebus.windows.net:9093;
security.protocol=SASL_SSL;
sasl.mechanism=OAUTHBEARER;
sasl.oauthbearer.token.endpoint.url=https://login.microsoftonline.com/<TENANT_ID>/oauth2/v2.0/token;
sasl.login.callback.handler.class=org.apache.kafka.common.security.oauthbearer.secured.OAuthBearerLoginCallbackHandler;
sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required
  clientId="<CLIENT_ID>"
  clientSecret="<CLIENT_SECRET>"
  scope="https://<NS>.servicebus.windows.net/.default";
```

(Real string is on a single line — formatted here for readability.)

## Token-audience sanity check

```bash
source eh_oauth.env
curl -s -X POST "$EH_TOKEN_URL" \
  -d grant_type=client_credentials \
  -d client_id=$CLIENT_ID \
  -d client_secret=$CLIENT_SECRET \
  -d scope=$EH_SCOPE \
  | python3 -c 'import sys,json,base64; t=json.load(sys.stdin)["access_token"];
                p=t.split(".")[1]; p+="="*(-len(p)%4);
                print(json.dumps(json.loads(base64.urlsafe_b64decode(p)),indent=2))' \
  | grep -E '"aud"|"appid"|"exp"'
```

Expect `aud = https://<NS>.servicebus.windows.net` and `appid = <CLIENT_ID>`.

## RBAC

The service principal of `$APP_NAME` must hold one of:

| Role | Allows |
|---|---|
| Azure Event Hubs Data Sender   | produce |
| Azure Event Hubs Data Receiver | consume |
| Azure Event Hubs Data Owner    | both (recommended for tests) |

Assigned by `setup_eh_oauthbearer.sh` at the **hub** scope.
Role propagation can take 1–3 minutes.

## Verified

- AMQP test on a Basic-SKU namespace produced **5/5** and consumed **5/5**
  via `ClientSecretCredential` (port 5671).
- Kafka test on the same Basic-SKU namespace correctly failed with the
  expected SKU-limitation broker message (token / RBAC / scope itself OK).
