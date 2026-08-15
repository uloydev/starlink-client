# starlink-client

[![ci](https://github.com/uloydev/starlink-client/actions/workflows/ci.yml/badge.svg)](https://github.com/uloydev/starlink-client/actions/workflows/ci.yml)

Go client for the Starlink dish gRPC API, generated from community `starlink.proto` definitions. Pure Go — no FFI, no external runtime.

## Status

Early development. Roadmap:

- `GetStatus` client with reconnect + timeout handling
- Telemetry decoding into plain Go types
- Demo against [starlink-simulator](https://github.com/uloydev/starlink-simulator)

## Requirements

- Go 1.26

## Development

```sh
make ci    # fmt + lint + vet + test -race + coverage gate
```

Workflow rules: `AGENTS.md`. Go idioms: `DEVELOPMENT.md`. TDD cycle: `TESTING.md`.

## License

MIT
