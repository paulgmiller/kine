# Kubernetes resource multiplexing (Hydra)

Mux exposes one etcd endpoint and stores each Kubernetes resource in its own
PostgreSQL schema. Point all replicas of a cluster at the same database.

```text
mux://postgres://user@host/cluster1
mux://postgres://kine@roach:26257/cluster1?sslmode=verify-full
```

Use a dedicated database per Kubernetes cluster. The URL path must contain a
single database name of 1–63 lowercase ASCII letters, digits, underscores or
hyphens. Both `postgres://` and `postgresql://` are accepted. Mux owns schema
selection and rejects `search_path`, `options`, `database` and `dbname` query
parameters. On CockroachDB it sets `serial_normalization=sql_sequence` so
`BIGSERIAL` allocates revisions from a SQL sequence.

## What gets created

Mux opens `kine_default` at startup and fails startup if it can't open it.
The first request for a resource creates or opens that schema, its `kine`
table, indexes and revision sequence. Each pool sets only that schema in
`search_path` on every connection. There is no fallback to `public.kine`.

| Storage key | Table in cluster1 |
| --- | --- |
| `/registry/health`, internal keys and keys outside the registry | `kine_default.kine` |
| `/registry/pods/default/api` | `kine_pods.kine` |
| `/registry/minions/node1` | `kine_minions.kine` |
| `/registry/services/specs/default/web` | `kine_services_specs.kine` |
| `/registry/services/endpoints/default/web` | `kine_services_endpoints.kine` |
| `/registry/example.org/widgets/default/a` | `kine_example_org_widgets.kine` |

A dotted first segment identifies an API group. Namespace and API version
don't change the destination. Long schema names get a deterministic hash
suffix to fit the 63-byte identifier limit. Quote names containing hyphens when
writing SQL manually.

- Pre-create the database and grant the login `CONNECT` and `CREATE` on it.
  If the database is missing, mux attempts to create it through a maintenance
  connection, which requires database creation privileges. A restricted login
  can instead own pre-created schemas without permission to create more.
  Provision new schemas before adding resources in that configuration.
- Use direct connections or session pooling. PostgreSQL initialization holds
  a session advisory lock while creating tables and indexes to serialize
  concurrent opens across replicas. Allow spare connections for setup.
- Each replica opens new resources sequentially. Existing resources continue
  serving requests. Pools, polling and compaction settings apply **per
  resource**. Budget connections across all resources and replicas. Pool
  metrics now use the `mux_resource` label in place of `mux_database`.
- Mux reports leader election enabled to K3s. Replicas share Kubernetes
  Lease objects. Mux never provisions servers or moves data between servers.

## Choosing a provider

The goal is to let the provider distribute writes by resource when the
workload warrants it. Hydra gives each resource a separate table, indexes
and revision sequence behind one endpoint. A provider can place whole
schemas or distribute the underlying tables and index ranges independently.
Several resources can share a node, and a hot resource can span nodes if
the engine supports splitting it. Hydra leaves placement and rebalancing
to the provider.

The integration tests cover PostgreSQL and CockroachDB. The other entries
are deployment candidates that still need compatibility testing.

| Option | How writes scale and what to check |
| --- | --- |
| PostgreSQL, [Cloud SQL](https://docs.cloud.google.com/sql/docs/postgres/replication), [standard Aurora PostgreSQL](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/Aurora.Endpoints.Cluster.html), [AlloyDB](https://docs.cloud.google.com/alloydb/docs/overview), [Azure HorizonDB](https://learn.microsoft.com/en-us/azure/horizondb/overview/overview) | Schemas share one primary writer. Separate logs can isolate watch and compaction work, but adding readers doesn't distribute writes. |
| [CockroachDB](https://www.cockroachlabs.com/glossary/distributed-db/range-shard/) | Distributes key ranges automatically. The provider can split and move data from hot resource tables independently while keeping small resources together. |
| [Azure PostgreSQL elastic clusters / Citus](https://learn.microsoft.com/en-us/azure/postgresql/configure-maintain/tutorial-microservices) | For whole-schema placement, enable `citus.enable_schema_based_sharding` before provisioning to distribute new schemas automatically. Verify sequence ordering and DDL through the coordinator. |
| [YugabyteDB Aeon](https://docs.yugabyte.com/stable/additional-features/colocation/) | Distributes tablets. Database colocation can put all schemas on one tablet. Check [sequence caching](https://docs.yugabyte.com/stable/api/ysql/the-sql-language/statements/ddl_create_sequence/) across sessions before relying on watch progress. |
| [Aurora PostgreSQL Limitless](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/limitless-architecture.html) | Standard tables share a shard. Sharding requires explicit columns and changes to SQL and unique keys. [Router-local sequence chunks](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/limitless-reference.DDL-limitations.html) can produce out-of-order revisions. |
| [Aurora DSQL](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-postgresql-compatibility-migration-guide.html) | One built-in database with [automatic partitioning by key](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-primary-keys.html). Requires work on DDL, locking and [revision allocation](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/create-sequence-syntax-support.html). |
| [Google Spanner PostgreSQL interface](https://docs.cloud.google.com/spanner/docs/named-schemas) | Named schemas require qualified table names. No schema search path. Its [bit-reversed sequences](https://docs.cloud.google.com/spanner/docs/primary-key-default-value) don't provide Kine revision ordering. |
| [MySQL](https://dev.mysql.com/doc/refman/8.0/en/create-database.html), [Vitess / PlanetScale](https://vitess.io/docs/24.0/user-guides/vschema-guide/overview/), [TiDB](https://docs.pingcap.com/tidbcloud/auto-increment/) | Future driver work. The resource name is passed separately to the opener. A MySQL opener could select a database, or Vitess could route to a configured keyspace. Verify ID ordering across writers. PostgreSQL search paths are specific to the current opener. |

## Revisions and maintenance

Lists, individual watches and single-key Kubernetes transactions stay within
one resource. Cross-resource ranges fail. Watches on a shared gRPC stream
report progress independently. Never compare revisions across resources.

Kubernetes writes a shared compaction marker in the default schema. Its
compaction RPC triggers best-effort cleanup of resources open on that replica.
With `--compact-interval=0`, each child uses its own current revision subject
to `--compact-min-retain`. With a positive interval each child's periodic
compactor handles cleanup. Mux returns `Unimplemented` because it cannot
report a global revision. Status sums sizes of resources open on that replica.

## Migrating from database templates

**This changes the storage layout.** Mux rejects old `{database}` templates.
Pointing the new binary at an empty database starts an empty store. There is
no automatic import.

Before switching an existing cluster, stop all writers and take a consistent
backup. Restore each old resource's table, indexes, sequence state and
compaction history into its corresponding schema, including `kine_default`.
Check routing for custom resources and renamed built-ins if upgrading from
catalog-based routing. Verify key counts, latest revisions and sequence
ownership and values before starting all replicas on the new URL. Keep
the original databases for rollback. Don't mix layouts across replicas.

## Integration tests

Use a disposable server. The test creates a uniquely named database on the
specified server and leaves it for inspection. The test role needs database
creation privileges.

```sh
KINE_MUX_TEST_DSN='postgres://root@localhost:26257/defaultdb?sslmode=disable' \
  go test ./pkg/drivers/mux -run '^TestCockroach$' -count=1
```

The same test accepts a PostgreSQL URL. For the permissions test, set
`KINE_MUX_PRECREATED_DSN` to a database where the test login owns
`kine_default`, cannot create schemas, and `kine_pods` is absent. Run
`TestPrecreatedCockroach` with that login.

## Comparing storage layouts

Use a fresh target for each round. Set the URL without the `mux://` prefix.
The benchmark writes data and leaves it in place.

```sh
export KINE_MUX_BENCH_DSN='postgres://postgres@localhost:5432/muxbench1?sslmode=disable'
go test ./pkg/drivers/mux -run '^$' -bench '^BenchmarkMux$' -cpu 4 -benchtime=1x
go test ./pkg/drivers/mux -run '^$' -bench '^BenchmarkMux$' -cpu 4 -benchtime=2000x
```

Read `ms/first-get` from the **first** command only. It averages the first
point read of each of four new resources (pods, events, secrets and leases)
after opening the default store and establishing the client connection.
The second command reuses those resources. Read `pairs/s` for the timed
2,000 iterations with four parallel workers. Each pair conditionally creates
a new 1 KiB value through the etcd API and reads it back, checking its
revision. Go's benchmark calibration also opens the resources, so a longer
run alone doesn't measure cold provisioning.

For the previous layout, use this same benchmark file with commit
`448234c` and a fresh database template such as `muxbench1_{database}`.
Add `serial_normalization=sql_sequence` to the CockroachDB URL for both
layouts to keep the connection settings equivalent.

### Local results

Medians from four paired rounds on one Linux host, alternating which layout
ran first. PostgreSQL 17 used fresh targets in the same local container on
tmpfs. CockroachDB v26.4.2 used a fresh single-node in-memory container for
each layout in each round. All clients used loopback. Parent database setup
and opening the default store are outside the first-get timer.

| Engine | Layout | First get per resource | Create + get pairs/s (min–max) |
| --- | --- | ---: | ---: |
| PostgreSQL | Database per resource | 57.4 ms | 2,492 (2,352–2,605) |
| PostgreSQL | Schema per resource | 40.7 ms | 2,109 (1,564–2,617) |
| CockroachDB | Database per resource | 1,717 ms | 497 (480–515) |
| CockroachDB | Schema per resource | 1,771 ms | 468 (458–515) |

Schema provisioning cut PostgreSQL first-access latency by 29% in this
sample. CockroachDB first access took about 3% longer. Median throughput
fell 15% on PostgreSQL and 6% on CockroachDB. The throughput ranges overlap,
and these short runs varied substantially. Repeat with production storage,
concurrency and a longer workload before attributing the differences to the
layout. This test doesn't measure multi-node scaling or watch latency.
