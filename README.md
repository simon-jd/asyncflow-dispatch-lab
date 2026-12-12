# AsyncFlow dispatch lab

When is change data capture worth running instead of polling PostgreSQL
every five seconds? This lab follows one append-only change from its source
commit to the first committed workflow instance in MySQL. The instance key
is the source change ID. No workflow execution is simulated.

## Check the measurement path

Use a local Linux Docker engine with Compose, Go 1.26, Bash, OpenSSL and curl.
Choose a writable scratch directory and a CPU list available to both Docker
and the current process. Ports 27400–27403 must be free on loopback.

```sh
go test ./...
export LAB_DATA="$(mktemp -d)"
export LAB_CPUS="$(awk '/Cpus_allowed_list/ {print $2}' /proc/self/status)"
scripts/with-stack --cdc scripts/selfcheck
```

The wrapper creates an isolated Compose project with fresh credentials and
bind mounts under `LAB_DATA`. It stops the project and removes its temporary
subdirectory when the command exits. The `--cdc` option adds a single KRaft
broker and Debezium Connect to PostgreSQL and MySQL. Use a trusted host since
the local Kafka and Connect ports are unauthenticated.

The self-check writes directly to both databases and checks that Connect
lists the PostgreSQL plugin. It does not run a connector or compare strategies.
See the [timestamp checks](docs/evidence/polling-vs-cdc/measurement.md)
for the clock, reconciliation and failure handling.
