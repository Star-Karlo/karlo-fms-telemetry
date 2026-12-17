#!/usr/bin/env bash
# Turn tracker settings on in production ingest, on the LIVE task definition.
#
#   scripts/set-tracker-gateway.sh
#
# Sets TRACKER_GATEWAY_KEY (see README, "Settings on the GPS trackers") from SSM
# /karlo-fms/tracker-gateway-key, created with a random value the first time. The
# task's execution role must be allowed to read it (FMS/infra jakarta/locals.tf,
# "tracker-gateway-key"), or the new tasks do not start. The GPS server needs the
# same key.
#
# Copies the revision the service is RUNNING, like set-vss-control.sh and for the
# same reason, and changes only this setting. Later deploys copy it forward.
#
#   DRY_RUN=1   show the before/after settings and register nothing
set -euo pipefail

REGION="${AWS_REGION:-ap-southeast-3}"
CLUSTER="${CLUSTER:-karlo-prod}"
SERVICE="${SERVICE:-karlo-prod-fms-ingest}"
PARAM="/karlo-fms/tracker-gateway-key"
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
SECRET_ARN="arn:aws:ssm:${REGION}:${ACCOUNT}:parameter${PARAM}"

if aws ssm get-parameter --region "$REGION" --name "$PARAM" --query Parameter.Name --output text >/dev/null 2>&1; then
  echo "key: $PARAM exists"
elif [ -n "${DRY_RUN:-}" ]; then
  echo "key: $PARAM missing (would be created)"
else
  python3 -I -c 'import secrets; print(secrets.token_hex(32))' |
    xargs -I{} aws ssm put-parameter --region "$REGION" --name "$PARAM" --type SecureString \
      --value {} --description "Key the GPS server presents to collect tracker commands" \
      --query Version --output text >/dev/null
  echo "key: $PARAM created"
fi

LIVE=$(aws ecs describe-services --region "$REGION" --cluster "$CLUSTER" --services "$SERVICE" \
  --query 'services[0].taskDefinition' --output text)
echo "live revision: $LIVE"

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
aws ecs describe-task-definition --region "$REGION" --task-definition "$LIVE" \
  --query taskDefinition > "$TMP/td.json"

python3 -I - "$TMP" "$SECRET_ARN" <<'PY'
import json, sys
tmp, arn = sys.argv[1:]
td = json.load(open(tmp + "/td.json"))
assert len(td["containerDefinitions"]) == 1, "expected exactly one container"
c = td["containerDefinitions"][0]
print("image:", c["image"])
print("before:", [s["valueFrom"] for s in c.get("secrets", []) if s["name"] == "TRACKER_GATEWAY_KEY"] or "not set")
c["secrets"] = [s for s in c.get("secrets", []) if s["name"] != "TRACKER_GATEWAY_KEY"]
c["secrets"].append({"name": "TRACKER_GATEWAY_KEY", "valueFrom": arn})
print("after: ", [arn])
for k in ("taskDefinitionArn", "revision", "status", "requiresAttributes", "compatibilities",
          "registeredAt", "registeredBy", "deregisteredAt"):
    td.pop(k, None)
json.dump(td, open(tmp + "/td-new.json", "w"))
PY

if [ -n "${DRY_RUN:-}" ]; then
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
echo "done"
