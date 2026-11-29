## Endpoint Format

```
postgres://username:password@hostname:port/database-name
```

If you only supply `postgres://` as the endpoint, kine will attempt to do the following:
* Connect to localhost using `postgres` as the username and password
* Create a database named `kubernetes`


## CockroachDB prefix primary key experiment

Set `KINE_COCKROACH_PREFIX_PRIMARY_KEY=true` with the existing `postgres://`
endpoint to create a fresh CockroachDB database with:

```sql
id BIGSERIAL CONSTRAINT kine_id_key UNIQUE,
name TEXT NOT NULL,
PRIMARY KEY (name, id)
```

Keep `serial_normalization=sql_sequence` in the endpoint, as required by the
existing CockroachDB SQL backend. For example:

```sh
KINE_COCKROACH_PREFIX_PRIMARY_KEY=true go run . \
  --endpoint 'postgres://root@localhost:26279/prefix?sslmode=disable&serial_normalization=sql_sequence'
```

The flag is experimental, CockroachDB-only, and defaults to false. An existing
`kine` table with the old primary key is rejected when the flag is enabled.
There is no migration yet. Reopening the new layout is supported; disabling the
flag does not revert a database that already uses it.

`name` already contains the full storage key, such as
`/registry/pods/default/example`. Leading with it groups object history by
resource storage prefix, namespace, and object. No Kubernetes path parser is
needed: cluster-scoped objects, arbitrary keys, and internal keys keep working.
This allows ranges to split along those boundaries; it does not assign a range
or node to every prefix or namespace.

All revisions remain globally unique and ordered. The separate unique ID index
is required by existing revision-only lookups, joins, gap filling, and polling.
The retry path recognizes its `kine_id_key` constraint as a revision collision.
Existing secondary indexes are retained for this initial comparison.

List/watch handoff, history retention, TTL, and global compaction retain the SQL
backend's behavior. This does not use native MVCC history or changefeeds and
requires no scoped revision API or etcd shim changes.

### Dependency on PR #856

This experiment is stacked on
[PR #856](https://github.com/k3s-io/kine/pull/856), head
`ebe1fb8db34048bd346fdc4bf3733c220f12a9be`. Its compaction fixes are inherited
from the parent branch and are not part of this change's diff. Compaction uses
READ COMMITTED and advances the marker only if its previous value matches the
value read by that compactor. A stale compactor rolls back its deletes and
reports the latest marker.

Appends continue to use READ COMMITTED. This experiment does not assume
SERIALIZABLE isolation for all operations.

### Remaining problems and tradeoffs

Keep these limitations even if a workaround becomes available:

- The sequence and ascending ID-leading indexes remain shared write machinery.
  Moving the primary key alone does not establish higher write throughput.
  Hash sharding those indexes could spread writes but would make ordered scans
  more expensive; that is outside this experiment.
- Watch polling remains global. It scans revisions across resource types and
  namespaces, fetches object rows, and filters events for subscribers.
- Compaction remains global. A revision interval can require deletes across
  many resource and namespace ranges in one transaction. PR #856 guards marker
  advancement; it does not remove that transaction's fanout.
- A resource-scoped list has a bounded name span, which may itself cover several
  ranges. Responses still consult global revision and compaction metadata.
  Revision-only joins and lookups can require an ID-index scan followed by
  lookups into different primary-key ranges. Single-object operations therefore
  are not guaranteed to touch only that object's range.
- Secondary index entries carry primary-key columns. Adding the full object
  path to the primary key can increase index storage and write amplification.
  Redundant indexes and query plans need a measured follow-up audit.
- Splitting by path does not guarantee balanced traffic: a hot resource,
  namespace, or object can remain hot. This layout has no placement policy.
- Existing-table migration, older CockroachDB versions, multi-node distribution,
  failover, and comparative throughput/latency remain to be validated. A
  single-node test cannot demonstrate horizontal scaling.

Independent per-resource revisions could localize counters, polling, metadata,
and compaction if their implementation also scopes those operations. They are
not required for a name-leading physical layout, and do not guarantee that a
large resource fits within one range.

### Validation

Run the schema integration check against an isolated CockroachDB server:

```sh
KINE_PREFIX_TEST_DSN='postgres://root@localhost:26279/defaultdb?sslmode=disable&serial_normalization=sql_sequence' \
  go test ./pkg/drivers/pgsql -run TestCockroachPrefixPrimaryKey -v
```

It checks fresh creation, reopening, global revision uniqueness across unrelated
resource keys, and rejection of an existing legacy layout.

The existing Kubernetes storage/watch tests built by `build-apiserver-tests`
can use the experiment by exporting `KINE_COCKROACH_PREFIX_PRIMARY_KEY=true`
and the corresponding `KINE_ENDPOINT`. Keep the standard global-revision test
fixtures and compaction tests. No native-driver exclusions are appropriate.

Validated on 2026-11-29 with CockroachDB v26.2.7 before stacking on the full
PR #856 branch (the same compaction fix was applied separately for those runs):

- Schema integration checks passed.
- `go test ./... -short` and `go vet` on the changed SQL/server packages passed.
- The complete upstream etcd3 storage/watch suite passed through both
  `postgres://` and `split://`: 70 top-level tests in each run, with no native
  driver exclusions. Only the repository's standard Kine test fixture changes
  were used. Direct polling used the default 1s; split polling used 50ms.
- A separate 2,000-row layout probe accepted explicit range splits at resource
  and namespace prefix boundaries. Its ordered revision query used the unique
  ID index. This establishes physical key ordering and available query paths,
  not automatic placement, multi-node scaling, or a performance improvement.

Local run artifacts: `/tmp/kine-prefix-upstream-direct.log`,
`/tmp/kine-prefix-upstream-split.log`, `/tmp/kine-prefix-short.log`, and
`/tmp/kine-prefix-layout.log` (probe SQL: `/tmp/kine-prefix-layout.sql`).
