# dbt-spark-livy

The `dbt-spark-livy` adapter allows you to use [dbt](https://www.getdbt.com/) along with [Apache spark-livy](https://spark.apache.org/) and [Cloudera Data Platform](https://cloudera.com) with Livy server support. This code bases use the dbt-spark project (https://github.com/dbt-labs/dbt-spark), and provides a Livy connectivity support over it. 

## Getting started

- [Install dbt](https://docs.getdbt.com/docs/installation)
- Read the [introduction](https://docs.getdbt.com/docs/introduction/) and [viewpoint](https://docs.getdbt.com/docs/about/viewpoint/)

## Running locally
A `docker-compose` environment starts a Spark Thrift server and a Postgres database as a Hive Metastore backend.
Note: dbt-spark now supports Spark 3.1.1 (formerly on Spark 2.x).

Python >= 3.8

dbt-core ~= 1.3.0

pyspark

sqlparams

requests_kerberos

requests-toolbelt

python-decouple


### Installing dbt-spark-livy

`pip install dbt-spark-livy`

### Profile Setup

```
demo_project:
  target: dev
  outputs:
    dev:
     type: spark_livy
     method: livy
     schema: my_db
     host: https://spark-livy-gateway.my.org.com/dbt-spark/cdp-proxy-api/livy_for_spark3/
     user: my_user
     password: my_pass
```

### Caveats
- While using livy , in the Livy UI if you notice sessions change state to dead from starting instead of idle, make sure there is a proper mapping for the user in the IDBroker mapping section 
- Actions > Manage Access > IDBroker Mappings . [Reference](https://docs.cloudera.com/cdf-datahub/7.2.15/flink-analyzing-data/topics/cdf-datahub-sa-create-idbroker-mapping.html)
- Also make sure the workload password is set either through UI or CLI. [Reference](https://docs.cloudera.com/management-console/cloud/user-management/topics/mc-setting-the-ipa-password.html)

## Apache Iceberg support

The adapter supports the Apache Iceberg table format via `file_format='iceberg'` for
tables, incremental models, seeds, and snapshots.

- Incremental strategies: `append`, `merge`, and `insert_overwrite` are all supported
  for Iceberg. `merge` uses `create or replace table` / `MERGE INTO` semantics.
- `incremental_predicates` are passed into the `MERGE ... ON` clause so the merge can
  prune the target instead of scanning the whole table.
- `tblproperties` sets table properties on create (for example Iceberg `format-version`
  or `write.merge.mode`).
- `on_schema_change: sync_all_columns` supports dropping columns for Iceberg tables.

Iceberg catalog/extension wiring must be provided via Spark configuration (see
`livy_session_parameters` in the profile or `spark_session_config` below).

Incremental merge example:

```sql
{{ config(
    materialized          = 'incremental',
    file_format           = 'iceberg',
    incremental_strategy   = 'merge',
    unique_key             = 'id',
    incremental_predicates = ["DBT_INTERNAL_DEST.event_date >= current_date - interval 7 days"],
    tblproperties          = {'format-version': '2', 'write.merge.mode': 'merge-on-read'}
) }}

select id, event_date, payload from {{ ref('source_events') }}
{% if is_incremental() %}
where event_date >= current_date - interval 7 days
{% endif %}
```

## Dynamic Spark session configuration

Apply Spark session settings per model with the `spark_session_config` config. Each
key/value is issued as a `SET key=value` statement before the model builds. This works
with the shared Livy SQL session, so set the properties each model needs (or a
project-level default via `+spark_session_config`).

```sql
{{ config(
    materialized         = 'incremental',
    file_format          = 'iceberg',
    incremental_strategy = 'insert_overwrite',
    partition_by         = ['event_date'],
    spark_session_config = {
      'spark.sql.shuffle.partitions': '400',
      'spark.sql.sources.partitionOverwriteMode': 'dynamic'
    }
) }}
select ...
```

## Supported features
Please see the original adapter documentation: https://github.com/dbt-labs/dbt-spark and https://docs.getdbt.com/reference/warehouse-profiles/spark-profile
