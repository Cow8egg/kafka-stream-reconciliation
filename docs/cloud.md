# Optional hosted compatibility runs

Only offline compilation, lock verification, JavaDoc, endpoint rejection and configuration checks have run. The Google check constructs the BigQuery sink. No cloud identity, provider permissions, hosted execution, billing, connectivity or result table has been verified.

```sh
cloud/run google check
cloud/run azure check
```

These wrappers resolve separate Maven profiles and compare runtime dependencies with [Google](../cloud/google.lock) and [Azure](../cloud/azure.lock) checksums. No credentials are needed for checks. They use network access for build dependencies unless already cached. All paid operations require explicit opt-in. Use disposable isolated resources and a budget alarm. Never supply an account key, access token or connection string on the command line.

## Google Managed Kafka → Dataflow → BigQuery

The [Google adapter](../cloud/google/Google.java) is a bounded **corrected snapshot** path. A single Dataflow worker consumes both partitions through the Kafka Java client, verifies all 27 synthetic payloads and groups by schedule, currency and hour. Beam writes nine corrected rows with histories and disputed versions through BigQuery file loads. The local unbounded stream and its restart tests remain separate.

1. Prepare an isolated project with enabled services, an empty two-partition topic named `synthetic-reconcile`, a regional bucket with an expiration policy and a matching BigQuery dataset. Use an attached private subnet with Private Google Access. Both the seeding host and worker must resolve and reach the managed broker. Confirm the [bootstrap address](https://docs.cloud.google.com/managed-service-for-apache-kafka/docs/view-cluster) and [Dataflow networking requirements](https://docs.cloud.google.com/dataflow/docs/guides/managed-service-for-apache-kafka).
2. Provide Application Default Credentials through a dedicated workload identity. Grant only the managed Kafka connection and topic operations needed for seeding, including metadata and end-offset reads. The submitting identity needs permission to stage and submit this job and act as its designated worker. Grant that worker Dataflow worker permissions, broker connect and topic read, staging object access, BigQuery job creation and write access limited to the lab dataset. No worker topic write is needed. The [Google login callback](https://docs.cloud.google.com/managed-service-for-apache-kafka/docs/quickstart-java) obtains OAuth tokens in process over SASL_SSL.
3. On the trusted launch host set non-secret environment values for the managed bootstrap address including port 9092, project, region, dataset, unique run suffix, staging bucket name, worker identity and full subnet URL. Use a fresh empty table name. The sink uses [FILE_LOADS](https://beam.apache.org/releases/javadoc/current/org/apache/beam/sdk/io/gcp/bigquery/BigQueryIO.Write.Method.html) with WRITE_EMPTY.

```sh
ALLOW_PAID_SYNTHETIC_LAB=yes cloud/run google seed "$BOOTSTRAP"
ALLOW_PAID_SYNTHETIC_LAB=yes cloud/run google submit "$BOOTSTRAP" \
  "$PROJECT:$DATASET.reconcile_$RUN" --project="$PROJECT" --region="$REGION" \
  --tempLocation="gs://$BUCKET/$RUN/tmp" --stagingLocation="gs://$BUCKET/$RUN/stage" \
  --serviceAccount="$WORKER" --subnetwork="$SUBNET_URL"
```

The submit command returns after submission. Monitor the job to its terminal state and cancel it if it exceeds the lab budget. Validate nine unique buckets, EUR values of 8500 and 700 for hours 0 and 1 respectively, and USD 3000 for hour 0 in each schedule. A disputed `X.1` belongs in every USD row. Compare those rows against the local independent SQL output. Dataflow retry behavior and exactly-once side effects have not been tested. The client JVM filter does not automatically configure remote workers. Evaluate the [remaining advisory](security.md) before submission.

## Azure Event Hubs

Use an Azure host with a system-assigned managed identity. Set `EVENTHUB_NAMESPACE` to the namespace name only. The dedicated empty event hub must be named `synthetic-reconcile`, have two partitions and support the Kafka endpoint. Grant Event Hubs Data Sender and Data Receiver on this event hub. The [Azure adapter](../cloud/azure/Azure.java) asks for a [namespace-specific token](https://learn.microsoft.com/en-us/azure/event-hubs/authenticate-application) through the managed identity SDK. It uses port 9093 with hostname validation and [SASL_SSL/OAUTHBEARER](https://learn.microsoft.com/en-us/azure/event-hubs/azure-event-hubs-kafka-overview).

```sh
ALLOW_PAID_SYNTHETIC_LAB=yes cloud/run azure probe
```

The probe publishes and reads back the same 27 payloads. A provider returning non-contiguous offsets, rejecting the client or returning an unexpected cutoff fails this compatibility contract. Capture the failed operation without recording credentials. Do not retry a partially seeded topic. Recreate only the dedicated synthetic resource.

| Capability | Local Kafka | Google path | Azure path |
|---|---|---|---|
| Two partitions, explicit assignment, seek and readback | Verified | Implemented, unrun | Implemented, unrun |
| Authentication | Private plaintext lab | ADC via OAuth, unrun | Managed identity via OAuth, unrun |
| Idempotent producer | Enabled | Disabled in probe | Disabled in probe |
| Crash after local sink ACK | Verified | Unmeasured | Unmeasured |
| Flink restart from checkpoints after process loss | Verified on one host | Unmeasured | Unmeasured |
| Transaction equivalence | Unmeasured | Unmeasured | Unmeasured |
| Corrected aggregate | H2 SQL verified | BigQuery sink constructed offline | No analytics sink |

After any hosted attempt stop active jobs, remove only the dedicated topic or event hub, table and staging prefix, revoke lab grants and tear down separately provisioned infrastructure. Check for residual charges. Neither wrapper provisions or deletes cloud infrastructure.
