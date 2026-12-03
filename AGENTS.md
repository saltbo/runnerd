# AGENTS.md

runnerd is a controller that keeps single-use GitHub Actions runners on Nomad
for every repository a GitHub App is installed on. Its positioning is in
[spec/README.md](spec/README.md), and why it is built this way in
[docs/adr/](docs/adr/).

## How do I check a change?

```sh
scripts/gate.sh
```

It is the CI gate too: formatting, vet, golangci-lint (with the import rules
that keep `internal/fleet` free of SDKs and adapters apart), a check that every
scenario in `spec/` has a test named `Test<Area>_<id>_...`, and the tests.

## Where does it run?

The deployment, including the `gh-runner` job a slot is dispatched from and the
ACL policies both jobs need, lives in the owner's cluster repository, not here:
`saltbo/mylab`, under `nomad/jobs/ci/`. A push to `main` publishes
`ghcr.io/saltbo/runnerd:main` and `:<commit sha>`; a `v*` tag publishes the
version.

## Handbook
Types: docker-service
Stage: development
Facts: image ghcr.io/saltbo/runnerd; deployed as Nomad job ci/runnerd in saltbo/mylab
Preview: none; it is a controller with one deployment, proved against the live cluster
Exceptions: none
