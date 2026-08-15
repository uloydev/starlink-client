# starlink-client

Go client for the Starlink dish gRPC API, generated from community `starlink.proto` definitions. Pure Go, no FFI.

## Status

Pre-M1. Roadmap: `GetStatus` client with reconnect + timeout handling, demo against [starlink-simulator](https://github.com/uloydev/starlink-simulator).

## Requirements

- Go 1.26

## Development

```sh
make ci    # fmt + lint + vet + test -race + coverage gate
```

Workflow rules: `AGENTS.md`. Go idioms: `DEVELOPMENT.md`. TDD cycle: `TESTING.md`.

## License

MIT
