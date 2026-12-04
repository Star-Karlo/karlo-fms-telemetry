#!/usr/bin/env bash
# Point production ingest at one VSS server, on the LIVE task definition.
#
#   scripts/switch-vss.sh karlo    Karlo's own VSS (vss-web.karlo.id)
#   scripts/switch-vss.sh gtrack   Gtrack's hosted VSS — the rollback
#
# Why a script and not Terraform: the ingest task definition has
# ignore_changes = [container_definitions] in FMS/infra/jakarta, so a changed
# environment variable there plans as "no changes" and never lands. This
# copies the revision the service is RUNNING (so the image CI deployed is
# kept), changes only the VSS settings, registers it and rolls the service.
#
# Before it touches anything it logs in to the target VSS with the password
# from SSM, so a wrong user or password stops here instead of in production.
# The password is never printed.
#
#   DRY_RUN=1   show the before/after VSS settings and register nothing
#   SKIP_LOGIN=1  skip the login check: before the user exists (with DRY_RUN),
#                 or when the login was verified minutes ago. Karlo's VSS
#                 refuses an account for ~10 min after a few quick logins
#                 (10082), and the new ingest task logs in right after this.
set -euo pipefail

TARGET="${1:-}"
REGION="${AWS_REGION:-ap-southeast-3}"
CLUSTER="${CLUSTER:-karlo-prod}"
SERVICE="${SERVICE:-karlo-prod-fms-ingest}"
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
SSM="arn:aws:ssm:${REGION}:${ACCOUNT}:parameter/karlo-fms"

case "$TARGET" in
  karlo)
    BASE="${VSS_KARLO_URL:-https://vss-web.karlo.id}"
    USER_NAME="${VSS_KARLO_USERNAME:-karlo-api}"
    PW_PARAM="vss-karlo-password"
    # Optional view-only user for the browser's video links. Unset, the
    # links carry karlo-api's token, as they carry StarKarlo's on gtrack.
    PLAYER_USER="${VSS_KARLO_PLAYER_USERNAME:-}"
    PLAYER_PARAM="${PLAYER_USER:+vss-karlo-player-password}"
    ;;
  gtrack)
    BASE="https://vss.gtrack.co.id"
    USER_NAME="StarKarlo"
    PW_PARAM="vss-password"
    PLAYER_USER=""
    PLAYER_PARAM=""
    ;;
  *)
    echo "usage: $0 karlo|gtrack" >&2
    exit 2
    ;;
esac

login() {
  local user="$1" param="$2"
  aws ssm get-parameter --region "$REGION" --with-decryption \
    --name "/karlo-fms/${param}" --query Parameter.Value --output text |
    python3 -I -c '
import hashlib, json, sys, urllib.request
base, user = sys.argv[1], sys.argv[2]
pw = sys.stdin.read().rstrip("\n")
body = json.dumps({"username": user, "password": hashlib.md5(pw.encode()).hexdigest()}).encode()
req = urllib.request.Request(base.rstrip("/") + "/vss/user/apiLogin.action", body,
                             {"Content-Type": "application/json"})
resp = json.load(urllib.request.urlopen(req, timeout=15))
if resp.get("status") != 10000:
    sys.exit("login as %s at %s refused: %s %s" % (user, base, resp.get("status"), resp.get("msg")))
print("login OK as %s at %s" % (user, base))
' "$BASE" "$user"
}

if [ -z "${SKIP_LOGIN:-}" ]; then
  login "$USER_NAME" "$PW_PARAM"
  if [ -n "$PLAYER_USER" ]; then
    login "$PLAYER_USER" "$PLAYER_PARAM"
  fi
fi

LIVE=$(aws ecs describe-services --region "$REGION" --cluster "$CLUSTER" --services "$SERVICE" \
  --query 'services[0].taskDefinition' --output text)
echo "live revision: $LIVE"

TMP=$(mktemp -d)
aws ecs describe-task-definition --region "$REGION" --task-definition "$LIVE" \
  --query taskDefinition > "$TMP/td.json"

python3 -I - "$TMP" "$BASE" "$USER_NAME" "$SSM/$PW_PARAM" "$PLAYER_USER" "${PLAYER_PARAM:+$SSM/$PLAYER_PARAM}" <<'PY'
import json, sys
tmp, base, user, pw_arn, player_user, player_arn = sys.argv[1:]
td = json.load(open(tmp + "/td.json"))
assert len(td["containerDefinitions"]) == 1, "expected exactly one container"
c = td["containerDefinitions"][0]

drop = {"VSS_BASE_URL", "VSS_USERNAME", "VSS_PUBLIC_URL", "VSS_PLAYER_USERNAME"}
env = [e for e in c.get("environment", []) if e["name"] not in drop]
env += [{"name": "VSS_BASE_URL", "value": base}, {"name": "VSS_USERNAME", "value": user}]
if player_user:
    env.append({"name": "VSS_PLAYER_USERNAME", "value": player_user})
c["environment"] = env

secrets = [s for s in c.get("secrets", []) if s["name"] not in {"VSS_PASSWORD", "VSS_PLAYER_PASSWORD"}]
secrets.append({"name": "VSS_PASSWORD", "valueFrom": pw_arn})
if player_user:
    secrets.append({"name": "VSS_PLAYER_PASSWORD", "valueFrom": player_arn})
c["secrets"] = secrets

for k in ("taskDefinitionArn", "revision", "status", "requiresAttributes", "compatibilities",
          "registeredAt", "registeredBy", "deregisteredAt"):
    td.pop(k, None)
json.dump(td, open(tmp + "/td-new.json", "w"))
PY

if [ -n "${DRY_RUN:-}" ]; then
  python3 -I -c '
import json, sys
for f in sys.argv[1:]:
    c = json.load(open(f))["containerDefinitions"][0]
    print(f.rsplit("/", 1)[1], c["image"])
    for e in c.get("environment", []) + c.get("secrets", []):
        if e["name"].startswith("VSS"):
            print("   ", e["name"], e.get("value", e.get("valueFrom")))
' "$TMP/td.json" "$TMP/td-new.json"
  rm -rf "$TMP"
  echo "DRY_RUN: nothing registered"
  exit 0
fi

NEW=$(aws ecs register-task-definition --region "$REGION" --cli-input-json "file://$TMP/td-new.json" \
  --query taskDefinition.taskDefinitionArn --output text)
echo "registered: $NEW"
aws ecs update-service --region "$REGION" --cluster "$CLUSTER" --service "$SERVICE" \
  --task-definition "$NEW" --query 'service.deployments[0].status' --output text
echo "waiting for the service to settle..."
aws ecs wait services-stable --region "$REGION" --cluster "$CLUSTER" --services "$SERVICE"

RUNNING=$(aws ecs list-tasks --region "$REGION" --cluster "$CLUSTER" --service-name "$SERVICE" \
  --desired-status RUNNING --query 'taskArns' --output text)
aws ecs describe-tasks --region "$REGION" --cluster "$CLUSTER" --tasks $RUNNING \
  --query 'tasks[].[taskDefinitionArn,containers[0].image,lastStatus]' --output text
aws ecs describe-task-definition --region "$REGION" --task-definition "$NEW" \
  --query 'taskDefinition.containerDefinitions[0].{env:environment[?starts_with(name,`VSS`)],secrets:secrets[?starts_with(name,`VSS`)]}' \
  --output json
rm -rf "$TMP"
echo "done: ingest now reads $BASE as $USER_NAME"
