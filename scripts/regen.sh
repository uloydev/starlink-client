#!/bin/sh
# Regenerates Go bindings from proto/dish.protoset.
# Requires: protoc >= 29, protoc-gen-go, protoc-gen-go-grpc on PATH.
#
# dish.protoset holds the device service descriptors extracted from a real
# dish (see proto/README.md). status.proto is hand-written because the
# descriptor embedded in the protoset is malformed for modern protobuf-go.
set -e

cd "$(dirname "$0")/.."

MODULE="github.com/uloydev/starlink-client"

mkdir -p pkg
rm -rf pkg/spacex.com

protoc --go_out=pkg --go-grpc_out=pkg \
  -I proto \
  --descriptor_set_in=proto/dish.protoset \
  spacex/api/device/device.proto \
  spacex/api/device/command.proto \
  spacex/api/device/common.proto \
  spacex/api/device/dish.proto \
  spacex/api/device/wifi.proto \
  spacex/api/device/wifi_config.proto \
  spacex/api/device/transceiver.proto

protoc --go_out=pkg --go-grpc_out=pkg \
  -I proto \
  proto/spacex/api/common/status/status.proto

find pkg/spacex.com -name "*.go" -exec sed -i "s|spacex.com/api|$MODULE/pkg/spacex.com/api|g" {} +
