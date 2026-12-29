#!/bin/bash
set -euo pipefail

TAG="${1:?Usage: push-to-ecr.sh <tag> (use the git SHA; ECR tags are immutable)}"
cd "$(dirname "$0")/.."

ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
REGION="${AWS_REGION:-$(aws configure get region 2>/dev/null || true)}"

if [[ -z "$REGION" ]]; then
    echo "Error: no AWS region set. Set AWS_REGION env var or run 'aws configure'." >&2
    exit 1
fi

ECR_HOST="$ACCOUNT_ID.dkr.ecr.$REGION.amazonaws.com"
IMAGE="$ECR_HOST/foodatlas-api"

# ECR rejects a second push of an existing tag, so a rerun of the same commit
# reuses the image that is already there.
if aws ecr describe-images --region "$REGION" --repository-name foodatlas-api \
    --image-ids "imageTag=$TAG" >/dev/null 2>&1; then
    echo "$IMAGE:$TAG already exists; skipping build and push."
    exit 0
fi

aws ecr get-login-password --region "$REGION" \
    | docker login --username AWS --password-stdin "$ECR_HOST"

docker build --platform linux/amd64 -t "foodatlas-api:$TAG" .
docker tag "foodatlas-api:$TAG" "$IMAGE:$TAG"
docker push "$IMAGE:$TAG"
