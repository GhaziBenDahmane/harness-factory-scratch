# Agent instructions

A scratch copy of the harness Go agent framework, for trying things out. See `README.md`.

## Toolchain

- Go 1.26 and Node 22. If `go` is not on the PATH, say so before changing Go code; do not report untested Go changes as verified.
- Docker is only needed for some tests. Postgres tests skip unless `HARNESS_TEST_DATABASE_URL` is set.

## Commands

- `make build`, `make web`, `make vet`, `make test`, `make ci` (see the `Makefile`).
- In `web/`: `npm ci`, `npm run typecheck`, `npm test`, `npm run build`.

## Rules

- Work on a branch and open a pull request.
- This repository is public: no secrets, private hostnames or personal data in code, commits or pull requests.
