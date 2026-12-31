#!/usr/bin/env bash
# Set production ingest's camera-control settings, on the LIVE task definition.
#
#   scripts/set-vss-control.sh
#
# Sets three things (see README, "Commands to the cameras"):
#   VSS_CALLBACK_BASE_URL  where VSS posts voice delivery reports
#                          (default https://fms-tracking.karlo.id)
#   VSS_CALLBACK_SECRET    from SSM /karlo-fms/vss-callback-secret, created
#                          with a random value the first time. The task's
#                          execution role must be allowed to read it
#                          (FMS/infra jakarta/locals.tf, "vss-callback-secret").
#   VSS_SETTINGS_WRITABLE  from $WRITABLE: comma-separated settings segments a
#                          write may change. Unset keeps the live value; an
#                          empty WRITABLE= makes settings read-only again.
#
# Same reason as switch-vss.sh for not using Terraform: the task definition
# ignores container_definitions. This copies the revision the service is
# RUNNING (keeping the deployed image), changes only these settings,
# registers it and rolls the service. Later deploys copy it forward.
#
#   DRY_RUN=1   show the before/after settings and register nothing
set -euo pipefail

REGION="${AWS_REGION:-ap-southeast-3}"
CLUSTER="${CLUSTER:-karlo-prod}"
SERVICE="${SERVICE:-karlo-prod-fms-ingest}"
CALLBACK_BASE="${CALLBACK_BASE:-https://fms-tracking.karlo.id}"
PARAM="/karlo-fms/vss-callback-secret"
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
SECRET_ARN="arn:aws:ssm:${REGION}:${ACCOUNT}:parameter${PARAM}"

if aws ssm get-parameter --region "$REGION" --name "$PARAM" --query Parameter.Name --output text >/dev/null 2>&1; then
  echo "callback secret: $PARAM exists"
elif [ -n "${DRY_RUN:-}" ]; then
  echo "callback secret: $PARAM missing (would be created)"
else
  # 22 characters: VSS refuses voice packages when the whole URL is too long.
  python3 -I -c 'import secrets; print(secrets.token_hex(11))' |
    xargs -I{} aws ssm put-parameter --region "$REGION" --name "$PARAM" --type SecureString \
      --value {} --description "Path secret of the URL VSS posts voice delivery reports to" \
      --query Version --output text >/dev/null
  echo "callback secret: $PARAM created"
fi

LIVE=$(aws ecs describe-services --region "$REGION" --cluster "$CLUSTER" --services "$SERVICE" \
  --query 'services[0].taskDefinition' --output text)
echo "live revision: $LIVE"

TMP=$(mktemp -d)
aws ecs describe-task-definition --region "$REGION" --task-definition "$LIVE" \
  --query taskDefinition > "$TMP/td.json"

WRITABLE_SET="${WRITABLE+set}"
python3 -I - "$TMP" "$CALLBACK_BASE" "$SECRET_ARN" "$WRITABLE_SET" "${WRITABLE:-}" <<'PY'
import json, sys
tmp, base, secret_arn, writable_set, writable = sys.argv[1:]
td = json.load(open(tmp + "/td.json"))
assert len(td["containerDefinitions"]) == 1, "expected exactly one container"
c = td["containerDefinitions"][0]

env = {e["name"]: e["value"] for e in c.get("environment", [])}
env["VSS_CALLBACK_BASE_URL"] = base
if writable_set:
    segs = [s.strip() for s in writable.split(",") if s.strip()]
    if segs:
        env["VSS_SETTINGS_WRITABLE"] = ",".join(segs)
    else:
        env.pop("VSS_SETTINGS_WRITABLE", None)
c["environment"] = [{"name": k, "value": v} for k, v in sorted(env.items())]

secrets = [s for s in c.get("secrets", []) if s["name"] != "VSS_CALLBACK_SECRET"]
secrets.append({"name": "VSS_CALLBACK_SECRET", "valueFrom": secret_arn})
c["secrets"] = secrets

for k in ("taskDefinitionArn", "revision", "status", "requiresAttributes", "compatibilities",
          "registeredAt", "registeredBy", "deregisteredAt"):
    td.pop(k, None)
json.dump(td, open(tmp + "/td-new.json", "w"))
PY

show() {
  python3 -I -c '
import json, sys
for f in sys.argv[1:]:
    c = json.load(open(f))["containerDefinitions"][0]
    print(f.rsplit("/", 1)[1], c["image"])
    for e in c.get("environment", []) + c.get("secrets", []):
        if e["name"] in ("VSS_CALLBACK_BASE_URL", "VSS_CALLBACK_SECRET", "VSS_SETTINGS_WRITABLE"):
            print("   ", e["name"], e.get("value", e.get("valueFrom")))
' "$@"
}

if [ -n "${DRY_RUN:-}" ]; then
  show "$TMP/td.json" "$TMP/td-new.json"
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
aws ecs describe-task-definition --region "$REGION" --task-definition "$NEW" --query taskDefinition > "$TMP/td-new.json"
show "$TMP/td-new.json"
rm -rf "$TMP"
echo "done"
