# 1. Demand comes from App webhooks and polling, not runner scale sets

GitHub's runner scale set API offers a message queue and capacity reporting,
but a scale set is registered per repository for repositories owned by a user
account, and runnerd serves every repository of such an account without
per-repository setup. So demand comes from the App's `workflow_job` webhook,
which covers every installed repository, and a just-in-time runner is
registered in the job's repository when it is needed.

Webhooks can be lost, so they only make the fleet fast. A poll of repositories
with recent activity every 10 seconds, and of all repositories every 10 minutes,
is what makes it correct. A poll replaces what is known about a repository only
for jobs nothing reported after the poll started, so an event that arrives
during a poll is not lost.
