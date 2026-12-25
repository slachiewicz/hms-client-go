# Metastore RPC census

Which Hive Metastore RPCs Spark, Trino and Flink issue for ordinary DDL and
DML, recorded by `internal/cmd/hmsrecord`, a proxy in front of a real
metastore. The list is the requirement set for a lightweight Go metastore
that can stand in for the Java images.

Run it with the `census` workflow (`.github/workflows/census.yml`, manual
dispatch). Each job uploads its JSON-lines call log and a per-method count.
The statements each engine runs are in this directory: `spark.sql`,
`trino.sql`, `flink.sql`.

## Results

Recorded 2026-12-25, run 51810753236, against `apache/hive:3.1.3` and
`apache/hive:4.2.1` (column suffix `/ 3` and `/ 4`):

- Spark 3.5.9 and 4.2.0. Against Hive 3.1.3, Spark's built-in Hive 2.3 client.
  Against Hive 4.2.1 that client fails on its first table read
  (`Invalid method name: 'get_table'`), so those legs set
  `spark.sql.hive.metastore.version` to the newest client each line supports:
  3.1.3 for Spark 3.5, 4.0.1 for Spark 4.2.
- Trino 483, Hive connector. Against Hive 4.2.1 it needs
  `hive.non-managed-table-writes-enabled=true`: Hive 4 turns a
  non-transactional managed table into an external one, and Trino refuses to
  write to it otherwise.
- Flink 1.20.5 with `flink-sql-connector-hive-3.1.3` 1.20.5 (Hive 3.1.3
  client) on both. Flink 2.x has no released Hive connector.

Counts are calls per run. The last column says whether `hmstest` already
implements the call.

| RPC | spark-3.5 / 3 | spark-3.5 / 4 | spark-4.2 / 3 | spark-4.2 / 4 | trino / 3 | trino / 4 | flink / 3 | flink / 4 | hmstest |
|---|---|---|---|---|---|---|---|---|---|
| `add_partition_with_environment_context` |  |  |  |  |  |  | 3 | 3 | no |
| `add_partitions` |  |  |  |  | 1 | 1 |  |  | no |
| `add_partitions_req` | 4 | 4 | 4 | 4 |  |  |  |  | yes |
| `alter_database` | 1 | 1 | 1 |  |  |  | 1 | 1 | yes |
| `alter_database_req` |  |  |  | 1 |  |  |  |  | no |
| `alter_partition` |  |  |  |  | 3 | 3 |  |  | no |
| `alter_partition_with_environment_context` |  |  |  |  |  |  | 2 | 2 | no |
| `alter_partitions` |  |  | 2 |  |  |  |  |  | yes |
| `alter_partitions_req` |  |  |  | 2 |  |  |  |  | yes |
| `alter_partitions_with_environment_context` | 2 | 2 |  |  |  |  |  |  | no |
| `alter_table_req` |  |  |  | 7 |  |  |  |  | no |
| `alter_table_with_environment_context` | 8 | 7 | 8 |  | 7 | 7 | 4 | 4 | no |
| `create_database` | 1 | 1 | 1 |  | 1 | 1 | 1 | 1 | yes |
| `create_database_req` |  |  |  | 1 |  |  |  |  | no |
| `create_function` | 1 | 1 | 1 | 1 |  |  | 1 | 1 | no |
| `create_table` |  |  |  |  | 3 | 3 |  |  | yes |
| `create_table_req` |  |  |  | 5 |  |  |  |  | no |
| `create_table_with_environment_context` | 5 | 5 | 5 |  |  |  | 3 | 3 | no |
| `drop_database` | 1 | 1 | 1 |  | 1 | 1 | 1 | 1 | yes |
| `drop_database_req` |  |  |  | 1 |  |  |  |  | no |
| `drop_function` | 1 | 1 | 1 | 1 |  |  | 1 | 1 | no |
| `drop_partition` |  |  |  |  | 1 | 1 |  |  | yes |
| `drop_partition_req` |  |  |  | 1 |  |  |  |  | no |
| `drop_partition_with_environment_context` | 1 | 1 | 1 |  |  |  | 1 | 1 | no |
| `drop_table` |  |  |  |  | 3 | 3 |  |  | yes |
| `drop_table_req` |  |  |  | 5 |  |  |  |  | no |
| `drop_table_with_environment_context` | 5 | 5 | 5 |  |  |  | 3 | 3 | no |
| `fetch_partition_names_req` |  |  |  | 1 |  |  |  |  | no |
| `get_all_databases` |  |  |  |  | 1 | 1 |  |  | yes |
| `get_all_tables` | 1 | 1 | 1 | 1 |  |  | 4 | 4 | yes |
| `get_database` | 187 | 176 | 114 |  | 5 | 5 | 45 | 45 | yes |
| `get_database_req` |  |  |  | 110 |  |  |  |  | no |
| `get_databases` | 1 | 1 | 1 | 1 |  |  | 4 | 4 | yes |
| `get_function` | 7 | 7 | 4 | 4 |  |  | 3 | 3 | no |
| `get_functions` | 1 | 1 | 1 | 1 |  |  | 1 | 1 | no |
| `get_not_null_constraints` |  |  |  |  |  |  | 22 | 22 | no |
| `get_part_specs_by_filter` |  |  |  |  |  |  | 1 | 1 | no |
| `get_partition` |  |  |  |  | 7 | 7 | 12 | 12 | no |
| `get_partition_names` | 1 | 1 | 1 |  | 3 | 3 | 1 | 1 | yes |
| `get_partition_names_ps` |  |  |  |  | 2 | 2 |  |  | yes |
| `get_partition_names_ps_req` |  |  |  | 8 |  |  |  |  | yes |
| `get_partition_with_auth` | 3 | 3 | 3 | 3 |  |  |  |  | no |
| `get_partitions_by_filter` | 2 | 2 | 2 |  |  |  |  |  | yes |
| `get_partitions_by_filter_req` |  |  |  | 2 |  |  |  |  | no |
| `get_partitions_by_names` |  |  |  |  | 5 | 5 | 2 | 2 | yes |
| `get_partitions_ps_with_auth` | 9 | 8 | 9 |  |  |  |  |  | no |
| `get_partitions_ps_with_auth_req` |  |  |  | 6 |  |  |  |  | no |
| `get_partitions_statistics_req` |  |  |  |  | 4 | 4 | 1 | 1 | no |
| `get_primary_keys` |  |  |  |  |  |  | 22 | 22 | no |
| `get_table` | 288 |  | 191 |  |  |  |  |  | not in 4.2.1 IDL |
| `get_table_meta` |  |  |  |  | 2 | 2 |  |  | no |
| `get_table_objects_by_name_req` |  |  |  | 3 |  |  |  |  | yes |
| `get_table_req` |  | 268 |  | 182 | 36 | 36 | 80 | 80 | yes |
| `get_table_statistics_req` |  |  |  |  | 6 | 6 | 9 | 9 | yes |
| `get_tables` | 2 | 2 | 2 |  |  |  |  |  | no |
| `get_tables_by_type` |  | 1 |  | 1 |  |  | 1 | 1 | no |
| `rename_partition` | 1 | 1 | 1 |  |  |  |  |  | no |
| `rename_partition_req` |  |  |  | 1 |  |  |  |  | no |
| `set_ugi` | 3 | 3 | 3 | 3 |  |  | 16 | 16 | yes |
| `shutdown` | 1 | 1 | 1 | 2 |  |  | 16 | 16 | not in 4.2.1 IDL |
| `update_partition_column_statistics` |  |  |  |  | 5 | 5 |  |  | no |
| `update_table_column_statistics` |  |  |  |  | 2 | 2 |  |  | no |

62 distinct RPCs; `hmstest` implements 22 of them.

Spark 4.2 on the Hive 4 client moves to the request-object API: every
database, table and partition call becomes its `*_req` form
(`create_table_req`, `get_database_req`, `get_partitions_by_filter_req`,
`fetch_partition_names_req`, ...). Spark 3.5 on the Hive 3.1 client only
swaps `get_table` for `get_table_req`. Trino and Flink issue the same calls
against both metastores.

## What the results mean for a Go metastore

- **Legacy `get_table`.** Spark's built-in Hive 2.3 client reads every table
  through `get_table`, which the Hive 4.2.1 IDL this repository generates
  from no longer declares and a real Hive 4 metastore no longer serves. A
  server that serves it, through a hand-written processor next to the
  generated ones, lets out-of-the-box Spark work where a Hive 4 metastore
  does not.
- **Three generations of the same call.** Depending on the client, the same
  operation arrives as the plain form, the `*_with_environment_context`
  form, or the Hive 4 `*_req` form. A server that serves all three
  generations serves every client in the census.
- **Partitions are updated in place.** Overwriting, renaming or relocating a
  partition and writing its statistics arrive as `alter_partition`,
  `alter_partitions`, `rename_partition` or one of their
  `_with_environment_context` and `_req` forms; each client uses its own.
- **`TRUNCATE` sent no `truncate_table`.** Spark truncated a table and a
  partition on Hive 3.1.3 without it. Spark rejects the statement on Hive
  4.2.1, where its managed tables have become external, and Trino's Hive
  connector does not support it, so those legs skip it. Flink was not tried.
- **`shutdown`** is the fb303 one-way call a Hive client sends when it
  closes. Accept it and do nothing.
- **Engine-specific groups:** functions (`get_function`, `get_functions`,
  `create_function`, `drop_function`) for Spark and Flink; constraints
  (`get_primary_keys`, `get_not_null_constraints`) for Flink; column
  statistics updates for Trino.

## Flink on a Hive 4 client (flink-connector-hive PR 37)

Flink 2.x has no released Hive connector.
[apache/flink-connector-hive#37](https://github.com/apache/flink-connector-hive/pull/37)
(FLINK-35515) adds a Hive 4 shim. The `flink-hive4-pr37` job builds it at
`b0ac9fdbbb` and runs `flink-hive4.sql` on Flink 2.0-preview1 against
`apache/hive:4.2.1`. In run 51810753236 every statement succeeded, through
the Hive 4 `*_req` API:

| RPC | calls |
|---|---|
| `get_table_req` | 71 |
| `get_database_req` | 34 |
| `get_not_null_constraints` | 20 |
| `get_primary_keys` | 20 |
| `set_ugi` | 16 |
| `shutdown` | 16 |
| `get_partition` | 12 |
| `get_table_statistics_req` | 7 |
| `alter_table_req` | 4 |
| `add_partition_with_environment_context` | 3 |
| `create_table_req` | 3 |
| `drop_table_with_environment_context` | 3 |
| `get_function` | 3 |
| `alter_partitions_req` | 2 |
| `get_all_tables` | 2 |
| `get_partitions_by_names_req` | 2 |
| `alter_database` | 1 |
| `create_database` | 1 |
| `create_function` | 1 |
| `drop_database_req` | 1 |
| `drop_function` | 1 |
| `drop_partition_with_environment_context` | 1 |
| `get_databases` | 1 |
| `get_functions` | 1 |
| `get_part_specs_by_filter` | 1 |
| `get_partition_names` | 1 |
| `get_partitions_statistics_req` | 1 |
| `get_table_objects_by_name_req` | 1 |
| `get_tables_by_type` | 1 |

Getting there took three classpath fixes, each a gap in the PR as built:

- The PR has no bundled `flink-sql-connector-hive-4.x` jar, unlike the
  2.3.10 and 3.1.3 lines, so the runtime classpath is assembled from the shim
  module's dependencies by hand.
- That dependency tree resolves `hadoop-common` 3.3.0 next to 3.3.6 for every
  other Hadoop artifact; catalog creation then fails with
  `NoClassDefFoundError: org/apache/hadoop/fs/LeaseRecoverable`.
- Packaging the connector with `-Phive4` hangs in maven-shade-plugin's
  dependency-reduced POM. The PR's CI only runs `mvn test`, so it does not
  reach that step; the job builds without `-Phive4` and puts the shim next to
  the connector, which loads it by reflection.

## Not covered yet

- A Hive 2.3 metastore.
- ACID and transactional tables, and the lock and transaction RPCs.
- Iceberg tables registered in the metastore, from Spark and Trino.
- SASL (PLAIN, Kerberos) and the HTTP transport. `hmsrecord` proxies such
  connections without recording their calls.

