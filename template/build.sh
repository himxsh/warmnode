#!/bin/sh
# build.sh TAG: build the node template image with the images of images.txt in it.
set -eu
cd "$(dirname "$0")"
tag=${1:?usage: build.sh TAG}
platform=${PLATFORM:-linux/amd64}
images=$(cat images.txt)
for i in $images; do docker pull -q --platform "$platform" "$i"; done
mkdir -p images
# shellcheck disable=SC2086
docker save --platform "$platform" -o images/warm.tar $images
docker build --platform "$platform" -t "$tag" .
