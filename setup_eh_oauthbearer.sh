#!/bin/bash
# ----------------------------------------------------------------------------
# setup_eh_oauthbearer.sh
#
# End-to-end: configure an existing Azure AD application as a Kafka
# SASL/OAUTHBEARER client for an Event Hub, then emit client.properties.
#
# Steps performed:
#   1. Resolve tenantId, app appId, and SP objectId from $APP_NAME
#   2. Mint (rotate) a client secret on the app (--append, 1 year)
#   3. Assign "Azure Event Hubs Data Owner" on the hub scope to the SP
#   4. Write ./client.properties for Kafka clients (>= 3.1)
#   5. Also write ./eh_oauth.env so other tools (Python, etc.) can source it
#
# Required env (defaults shown):
#   RG=<resource-group>
#   NS=<eventhub-namespace>
#   HUB=<eventhub-name>
#   APP_NAME=<aad-app-display-name>
#
# Optional:
#   ROLE="Azure Event Hubs Data Owner"   # or Data Sender / Data Receiver
#   SECRET_DISPLAY_NAME=kafka-oauth
#   SECRET_YEARS=1
#   OUT_DIR=$PWD
# ----------------------------------------------------------------------------
set -euo pipefail

: "${RG:?set RG=<resource-group>}"
: "${NS:?set NS=<eventhub-namespace>}"
: "${HUB:?set HUB=<eventhub-name>}"
: "${APP_NAME:?set APP_NAME=<aad-app-display-name>}"
: "${ROLE:=Azure Event Hubs Data Owner}"
: "${SECRET_DISPLAY_NAME:=kafka-oauth}"
: "${SECRET_YEARS:=1}"
: "${OUT_DIR:=$PWD}"

# --- flags ------------------------------------------------------------------
PRINT_CS=0
for arg in "$@"; do
  case "$arg" in
    --print-connection-string|-p) PRINT_CS=1 ;;
    -h|--help)
      cat <<HLP
usage: $(basename "$0") [--print-connection-string]

env: RG NS HUB APP_NAME [ROLE SECRET_DISPLAY_NAME SECRET_YEARS OUT_DIR]

--print-connection-string  also emit a single-line Kafka OAUTHBEARER
                           "connection string" to stdout (and write it
                           to \$OUT_DIR/connection_string.txt, mode 600).
HLP
      exit 0 ;;
  esac
done

log() { printf '\033[1;36m[%s]\033[0m %s\n' "$(date +%H:%M:%S)" "$*"; }
die() { printf '\033[1;31mERROR:\033[0m %s\n' "$*" >&2; exit 1; }

command -v az >/dev/null || die "az CLI not on PATH"
az account show >/dev/null 2>&1 || die "run 'az login' first"

log "config: RG=$RG NS=$NS HUB=$HUB APP_NAME=$APP_NAME ROLE='$ROLE'"

# --- 1. resolve identities --------------------------------------------------
TENANT_ID=$(az account show --query tenantId -o tsv)
SUB_ID=$(az account show --query id -o tsv)

CLIENT_ID=$(az ad app list --display-name "$APP_NAME" --query "[0].appId" -o tsv)
[[ -n "$CLIENT_ID" && "$CLIENT_ID" != "null" ]] || die "AAD app '$APP_NAME' not found"

SP_OBJECT_ID=$(az ad sp list --display-name "$APP_NAME" --query "[0].id" -o tsv)
if [[ -z "$SP_OBJECT_ID" || "$SP_OBJECT_ID" == "null" ]]; then
  log "no SP for app, creating one"
  SP_OBJECT_ID=$(az ad sp create --id "$CLIENT_ID" --query id -o tsv)
fi

log "TENANT_ID=$TENANT_ID"
log "CLIENT_ID=$CLIENT_ID"
log "SP_OBJECT_ID=$SP_OBJECT_ID"

# --- 2. mint a client secret -----------------------------------------------
log "minting client secret '$SECRET_DISPLAY_NAME' (valid ${SECRET_YEARS}y)"
CLIENT_SECRET=$(az ad app credential reset \
  --id "$CLIENT_ID" --append \
  --years "$SECRET_YEARS" \
  --display-name "$SECRET_DISPLAY_NAME" \
  --query password -o tsv)
[[ -n "$CLIENT_SECRET" ]] || die "failed to mint client secret"

# --- 3. RBAC on the hub scope ----------------------------------------------
HUB_SCOPE="/subscriptions/$SUB_ID/resourceGroups/$RG/providers/Microsoft.EventHub/namespaces/$NS/eventhubs/$HUB"
log "ensuring role '$ROLE' on $HUB_SCOPE"

EXISTING=$(az role assignment list \
  --assignee "$SP_OBJECT_ID" \
  --scope "$HUB_SCOPE" \
  --role "$ROLE" \
  --query "[0].id" -o tsv 2>/dev/null || true)

if [[ -n "$EXISTING" && "$EXISTING" != "null" ]]; then
  log "role assignment already present: $EXISTING"
else
  az role assignment create \
    --assignee-object-id "$SP_OBJECT_ID" \
    --assignee-principal-type ServicePrincipal \
    --role "$ROLE" \
    --scope "$HUB_SCOPE" >/dev/null
  log "role assignment created (may take 1-3 min to propagate)"
fi

# --- 4. write client.properties --------------------------------------------
mkdir -p "$OUT_DIR"
CP="$OUT_DIR/client.properties"
cat > "$CP" <<EOF
# Kafka SASL/OAUTHBEARER client config for Azure Event Hubs
# generated $(date -u +%Y-%m-%dT%H:%M:%SZ) by setup_eh_oauthbearer.sh
bootstrap.servers=${NS}.servicebus.windows.net:9093
security.protocol=SASL_SSL
sasl.mechanism=OAUTHBEARER
sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required \\
  clientId="${CLIENT_ID}" \\
  clientSecret="${CLIENT_SECRET}" \\
  scope="https://${NS}.servicebus.windows.net/.default";
sasl.oauthbearer.token.endpoint.url=https://login.microsoftonline.com/${TENANT_ID}/oauth2/v2.0/token
sasl.login.callback.handler.class=org.apache.kafka.common.security.oauthbearer.secured.OAuthBearerLoginCallbackHandler
EOF
chmod 600 "$CP"
log "wrote $CP (mode 600)"

# --- 5. write eh_oauth.env --------------------------------------------------
ENVF="$OUT_DIR/eh_oauth.env"
cat > "$ENVF" <<EOF
# source this to populate the standard env vars
export TENANT_ID="${TENANT_ID}"
export CLIENT_ID="${CLIENT_ID}"
export CLIENT_SECRET="${CLIENT_SECRET}"
export NS="${NS}"
export HUB="${HUB}"
export EH_BOOTSTRAP="${NS}.servicebus.windows.net:9093"
export EH_SCOPE="https://${NS}.servicebus.windows.net/.default"
export EH_TOKEN_URL="https://login.microsoftonline.com/${TENANT_ID}/oauth2/v2.0/token"
EOF
chmod 600 "$ENVF"
log "wrote $ENVF (mode 600)"

# --- 6. optional: emit single-line connection string -----------------------
CS="bootstrap.servers=${NS}.servicebus.windows.net:9093;security.protocol=SASL_SSL;sasl.mechanism=OAUTHBEARER;sasl.oauthbearer.token.endpoint.url=https://login.microsoftonline.com/${TENANT_ID}/oauth2/v2.0/token;sasl.login.callback.handler.class=org.apache.kafka.common.security.oauthbearer.secured.OAuthBearerLoginCallbackHandler;sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required clientId=\"${CLIENT_ID}\" clientSecret=\"${CLIENT_SECRET}\" scope=\"https://${NS}.servicebus.windows.net/.default\";"

CSF="$OUT_DIR/connection_string.txt"
printf '%s\n' "$CS" > "$CSF"
chmod 600 "$CSF"
log "wrote $CSF (mode 600)"

if [[ "$PRINT_CS" == "1" ]]; then
  echo
  echo "=== Kafka SASL/OAUTHBEARER connection string ==="
  echo "$CS"
  echo "================================================"
fi

cat <<EOF

------------------------------------------------------------------
Done.

Quick test (Apache Kafka >= 3.1 console producer):
  kafka-console-producer.sh \\
    --bootstrap-server ${NS}.servicebus.windows.net:9093 \\
    --producer.config $CP \\
    --topic ${HUB}

Python:
  source $ENVF
  python3 -c 'import os; print(os.environ["EH_BOOTSTRAP"], os.environ["EH_SCOPE"])'

Verify the token's audience:
  curl -s -X POST "\$EH_TOKEN_URL" \\
    -d "grant_type=client_credentials" \\
    -d "client_id=\$CLIENT_ID" \\
    -d "client_secret=\$CLIENT_SECRET" \\
    -d "scope=\$EH_SCOPE" \\
    | python3 -c 'import sys,json,base64; t=json.load(sys.stdin)["access_token"]; p=t.split(".")[1]; p+="="*(-len(p)%4); print(json.dumps(json.loads(base64.urlsafe_b64decode(p)), indent=2))' \\
    | grep -E '"aud"|"appid"|"exp"'
------------------------------------------------------------------
EOF
