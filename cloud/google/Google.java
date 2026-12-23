package reconcile;

import com.google.api.services.bigquery.model.*;
import com.google.cloud.hosted.kafka.auth.GcpLoginCallbackHandler;
import java.util.*;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.values.*;

/** Finite Google Managed Kafka to Dataflow to BigQuery compatibility experiment. */
public final class Google {
  private Google() {}

  static Map<String, Object> config(String endpoint) {
    if (!endpoint.matches(
        "bootstrap[.][a-z0-9-]+[.][a-z0-9-]+[.]managedkafka[.][a-z0-9-]+[.]cloud[.]goog:9092"))
      throw new IllegalArgumentException(
          "Expected a Google Managed Kafka bootstrap address with port 9092");
    return Common.oauth(endpoint, GcpLoginCallbackHandler.class);
  }

  private static final class Read extends DoFn<String, String> {
    @ProcessElement
    public void read(@Element String endpoint, OutputReceiver<String> out) throws Exception {
      Common.snapshot(config(endpoint)).forEach(out::output);
    }
  }

  private static final class Aggregate extends DoFn<KV<String, Iterable<String>>, TableRow> {
    @ProcessElement
    public void write(@Element KV<String, Iterable<String>> group, OutputReceiver<TableRow> out) {
      Settlement s = Settlement.resolve(group.getValue());
      out.output(
          new TableRow()
              .set("bucket", group.getKey())
              .set("cents", s.amount())
              .set("history", s.history())
              .set("disputes", s.conflicts()));
    }
  }

  static BigQueryIO.Write<TableRow> sink(String table) {
    if (!table.matches("[a-z][a-z0-9-]{4,28}[a-z0-9]:[A-Za-z0-9_]+[.]reconcile_[a-z0-9_]+"))
      throw new IllegalArgumentException("Expected project:dataset.reconcile_SUFFIX");
    return BigQueryIO.writeTableRows()
        .to(table)
        .withSchema(
            new TableSchema()
                .setFields(
                    List.of(
                        new TableFieldSchema().setName("bucket").setType("STRING"),
                        new TableFieldSchema().setName("cents").setType("INTEGER"),
                        new TableFieldSchema().setName("history").setType("STRING"),
                        new TableFieldSchema().setName("disputes").setType("STRING"))))
        .withMethod(BigQueryIO.Write.Method.FILE_LOADS)
        .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_EMPTY)
        .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_IF_NEEDED);
  }

  /**
   * Checks offline configuration, seeds a dedicated empty topic or submits a bounded batch job.
   *
   * @param args check, seed with endpoint, or submit with endpoint, table and Dataflow options
   * @throws Exception on configuration, identity, network or submission failure
   */
  public static void main(String[] args) throws Exception {
    if (args[0].equals("check")) {
      Common.check(config("bootstrap.demo.us-central1.managedkafka.sandbox.cloud.goog:9092"));
      sink("demo-project:lab.reconcile_first");
      try {
        config("bootstrap.demo.us-central1.managedkafka.sandbox.cloud.goog.evil:9092");
        throw new AssertionError();
      } catch (IllegalArgumentException expected) {
        System.out.println("Google offline endpoint and BigQuery sink checks passed");
      }
      return;
    }
    var props = config(args[1]);
    if (args[0].equals("seed")) {
      Broker.seed(props, false);
      return;
    }
    if (!args[0].equals("submit")) throw new IllegalArgumentException("Use check, seed or submit");
    var options = new ArrayList<>(Arrays.asList(args).subList(3, args.length));
    options.add("--runner=DataflowRunner");
    options.add("--maxNumWorkers=1");
    options.add("--numWorkers=1");
    options.add("--usePublicIps=false");
    var pipeline =
        Pipeline.create(
            PipelineOptionsFactory.fromArgs(options.toArray(String[]::new))
                .withValidation()
                .create());
    pipeline
        .apply(Create.of(args[1]))
        .apply(ParDo.of(new Read()))
        .apply(
            WithKeys.of((String row) -> Event.parse(row).key())
                .withKeyType(TypeDescriptors.strings()))
        .apply(GroupByKey.create())
        .apply(ParDo.of(new Aggregate()))
        .apply(sink(args[2]));
    pipeline.run();
    System.out.println(
        "Submitted. Inspect final job status and table before claiming successful delivery.");
  }
}
