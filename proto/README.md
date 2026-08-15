# proto

`dish.protoset` is a compiled FileDescriptorSet of the Starlink dish gRPC
protocol (`SpaceX.API.Device.Device`).

## Provenance

- Extracted from a Starlink dish by the [starlink-grpc-tools](https://github.com/sparky8512/starlink-grpc-tools) project (public domain / Unlicense).
- This copy vendored from [starlink-community/starlink-grpc-go](https://github.com/starlink-community/starlink-grpc-go) (MIT), which hosts the same protoset under `proto/dish.protoset`.

The protocol is undocumented by Starlink and subject to change with dish
firmware updates.

## Regenerating bindings

```sh
./scripts/regen.sh
```

Requires `protoc` (>= 3.19) and Go plugins `protoc-gen-go`, `protoc-gen-go-grpc`.
Generated code lives in `pkg/spacex.com/api/` and is committed.
