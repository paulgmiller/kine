# Kubernetes resource multiplexing

Mux supports PostgreSQL and CockroachDB through the PostgreSQL driver. Use a
`postgres://` or `postgresql://` child template. For example, on CockroachDB set the Kine endpoint to
`mux://postgres://kine@roach:26257/cluster1_{database}?sslmode=verify-full&serial_normalization=sql_sequence`.
The mux opens `default` at startup and returns an error if it cannot open it.
Resource databases open on first use. One goroutine opens them sequentially. Requests for
already-open databases can proceed while another database opens. It reports leader election enabled to K3s.
Multiple control-plane servers must share the same backing data, including the
Kubernetes Lease objects used for election. Pool and compaction settings apply to **each** child. Give the login
CREATEDB or pre-create the databases and grant schema and data access.
The integration test runs against CockroachDB.

Database names follow the storage key under `/registry/`. For example, pods use
`cluster1_pods` and nodes use `cluster1_minions`. A dotted first segment is an
API group: `/registry/example.org/widgets/` uses `cluster1_example_org_widgets`
across namespaces and API versions. Services and endpoints use `services_specs`
and `services_endpoints`. Internal keys such as `/registry/health` and keys
outside the registry use `default`. Long names receive a deterministic hash
suffix to fit the database identifier limit.

Every replica must use the same template. When upgrading from catalog-based
routing, migrate custom resources from the default database and move any
built-ins whose old database names differ from their storage paths (including
nodes, services, endpoints, and CRD definitions) before switching replicas.
Opening a child creates or opens its database without copying existing keys.

A revision belongs to one database. Lists, watches, and single-key Kubernetes
transactions must stay within that database. Cross-database ranges return an error. A kube-apiserver compaction request
triggers a best-effort pass over the databases open on the receiving replica.
With Kine's default `--compact-interval=0`, each child compacts at its own
current revision, subject to `--compact-min-retain`. With a positive interval,
the child's periodic compactor handles cleanup. Mux returns `Unimplemented`
to the caller because it cannot report endpoint-wide compaction. Kubernetes
still sees one endpoint and writes one shared compaction marker before the RPC.
Status sums the sizes reported
by the databases opened on that replica.

Run the public API integration test against a disposable CockroachDB cluster:

```sh
KINE_MUX_TEST_DSN='postgres://kine@localhost:26257/{database}?sslmode=disable&serial_normalization=sql_sequence' \
  go test ./pkg/drivers/mux -run TestCockroach -count=1
```

The test creates uniquely named databases in the supplied cluster.
