#!/usr/bin/env bash

VERSION=$(date +%Y-%m-%dT%H.%M.%S)-$(git log -1 --pretty=format:"%h")
REVISION=$(git rev-parse HEAD)$(git diff --quiet HEAD || echo -dirty)
NAME=brev
IMAGE_NAME=modfin/${NAME}

docker build -f ./Dockerfile \
    --label "org.opencontainers.image.revision=${REVISION}" \
    --label "org.opencontainers.image.source=https://github.com/modfin/brev" \
    --label "se.modularfinance.image.path=." \
    -t ${IMAGE_NAME}:latest \
    -t ${IMAGE_NAME}:${VERSION} \
    . || exit 1

docker push ${IMAGE_NAME}:latest || exit 1
docker push ${IMAGE_NAME}:${VERSION} || exit 1
docker rmi -f ${IMAGE_NAME}:latest || exit 1
docker rmi -f ${IMAGE_NAME}:${VERSION} || exit 1
