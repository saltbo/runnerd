# runnerd

runnerd keeps GitHub Actions runners ready on a Nomad cluster for every
repository a GitHub App is installed on, so private repositories run their CI on
machines their owner already has instead of on hosted minutes.

It is for one owner or team running Nomad. It registers single-use runners on
demand, per job, with no per-repository setup, and keeps a few started ahead so
a job is picked up within seconds.

It does not manage machines, build runner images, serve a web console, or keep
a database. Machines are Nomad clients, runners use a published runner image
that carries what GitHub's hosted image has, configuration is environment
variables, and all state is read back from GitHub and Nomad.

| Feature | Behavior |
| --- | --- |
| [supply.feature](supply.feature) | How many runners exist and which repository each serves |
| [webhook.feature](webhook.feature) | How job events reach the fleet |
| [isolation.feature](isolation.feature) | What one slot can learn about another |
