#!/bin/sh
# Build the standard runtime stage from a trusted, already compiled Linux binary.
set -eu
: "${1:?usage: deploy/package-binary.sh path/to/chaski image:tag [platform]}"
: "${2:?specify an image tag}"
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
cp "$1" "$dir/chaski"
chmod 755 "$dir/chaski"
sed -n '/^FROM debian:.* AS runtime/,$p' "$(dirname "$0")/../Dockerfile" |
  sed 's@COPY --from=builder /src/target/release/chaski @COPY chaski @' > "$dir/Dockerfile"
docker buildx build --load --platform "${3:-linux/amd64}" -t "$2" "$dir"
