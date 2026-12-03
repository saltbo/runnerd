# 2. A runner is a dispatched Nomad job that waits for its assignment

Each runner is one dispatch of the parameterized job `gh-runner`. Nomad places
it, queues it when no node has room, and cleans it up, so runnerd keeps no queue
and no database: each reconcile reads the slots from Nomad and the jobs from
GitHub and converges.

A just-in-time configuration names one repository, and which repository needs
the next runner is unknown in advance. So a slot starts without one, with its
image pulled and its Docker daemon up, and its `runnerd slot` task waits on the
Nomad Variable `nomad/jobs/gh-runner/slots/<dispatch id>`. runnerd writes the
configuration there when it assigns the slot, with a create-only write so a slot
is never assigned twice. The slot reads it through the Nomad task API, so it
needs no network route to runnerd, and a node outside the private network only
reaches the Nomad servers.

Nomad gives a dispatched job its parent's workload identity, so every slot can
read every assignment. The runner configuration is therefore sealed to a key
pair the slot's waiter makes and keeps in memory. The waiter leaves the public
key in its own task directory, and runnerd reads it through the allocation file
API, so no other slot can substitute its own. A slot is handed out only once its
waiter runs, and no runner is registered for a slot that is still starting.

runnerd binds to Nomad and nothing else: a machine joins the fleet by joining
the cluster as a client in the runner job's constraints.
