# runnerd

Single-use GitHub Actions runners on your Nomad cluster, for every repository a
GitHub App is installed on. A queued job gets a runner within seconds; each
runner takes one job and is gone.

## How it works

runnerd receives the App's `workflow_job` events and polls the App's
repositories as a safety net. For each queued job whose `runs-on` labels are
all among `RUNNER_LABELS`, it registers a just-in-time runner in that
repository and hands it to a slot: a dispatched instance of the parameterized
Nomad job `gh-runner`, which runs the runner next to its own Docker daemon. A
few slots are started ahead of demand, so handing one out takes as long as
starting the runner process, and a repository that ran a job recently keeps
one runner registered and listening, so its next job starts at once.

## Running it

runnerd runs as a Nomad service with workload identity. It needs:

- a GitHub App with repository permissions *Administration: write* and
  *Actions: read*, subscribed to *Workflow job*, with its webhook pointed at
  `https://<runnerd>/webhook`;
- the parameterized job `gh-runner`, whose tasks run `runnerd slot` and then
  the runner (see `nomad/jobs/ci/` in [saltbo/mylab](https://github.com/saltbo/mylab)
  for a working pair);
- an ACL policy for its identity that may dispatch, read and deregister jobs
  and write variables under `nomad/jobs/gh-runner/slots/`, and one for
  `gh-runner` that may read them.

## Configuration

| Variable | Meaning | Default |
| --- | --- | --- |
| `GITHUB_APP_ID` | The App's id | required |
| `GITHUB_APP_PRIVATE_KEY` | The App's private key, PEM | required |
| `GITHUB_WEBHOOK_SECRET` | The App's webhook secret | required |
| `RUNNER_LABELS` | Comma-separated labels every runner gets; a job is served when all its labels are among them | required |
| `WARM_RUNNERS` | Slots kept started without a repository | 1 |
| `MAX_RUNNERS` | Slots at most, warm and assigned | 4 |
| `SERVE_PUBLIC_REPOS` | `true` serves public repositories too. Their pull requests can come from anyone, and runners have a privileged Docker daemon, so they are left to GitHub's hosted runners, which are free for them | `false` |
| `LISTEN` | HTTP address for `/webhook`, `/metrics` and `/healthz` | `:8080` |

The Nomad address, token and namespace come from the usual `NOMAD_*`
variables.

## Metrics

`runnerd_job_wait_seconds` is the time from a served job being queued to a
runner starting it, the number runnerd exists to keep low. The other
`runnerd_*` series count assignments, launches, retirements and slots by state.

## Development

```sh
scripts/gate.sh
```
