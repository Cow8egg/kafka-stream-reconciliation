package reconcile;

import com.fasterxml.jackson.databind.*;
import java.io.IOException;
import java.net.URI;
import java.net.http.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * A Flink cluster of real operating system processes: one job manager and one task manager. Each
 * can be killed without warning. Listens on loopback only.
 */
final class Cluster implements AutoCloseable {
  private static final String REST = "http://127.0.0.1:8081";
  private static final Duration PATIENCE = Duration.ofSeconds(90);

  private final int checkpointMillis;
  private final Path conf;
  private final Path checkpoints;
  private final HttpClient http = HttpClient.newHttpClient();
  private final ObjectMapper json = new ObjectMapper();
  private Process jobs;
  private Process tasks;

  Cluster(Path dir, int checkpointMillis) throws IOException {
    this.checkpointMillis = checkpointMillis;
    conf = Files.createDirectory(dir.resolve("conf"));
    checkpoints = Files.createDirectory(dir.resolve("checkpoints"));
    Path work = Files.createDirectory(dir.resolve("flink"));
    Files.writeString(
        conf.resolve("config.yaml"),
        String.join(
            "\n",
            "jobmanager.rpc.address: 127.0.0.1",
            "jobmanager.bind-host: 127.0.0.1",
            "taskmanager.host: 127.0.0.1",
            "taskmanager.bind-host: 127.0.0.1",
            "rest.address: 127.0.0.1",
            "rest.bind-address: 127.0.0.1",
            "rest.port: 8081",
            "taskmanager.numberOfTaskSlots: 2",
            "taskmanager.cpu.cores: 2.0",
            "taskmanager.memory.task.heap.size: 512m",
            "taskmanager.memory.task.off-heap.size: 0m",
            "taskmanager.memory.framework.heap.size: 128m",
            "taskmanager.memory.framework.off-heap.size: 64m",
            "taskmanager.memory.jvm-metaspace.size: 192m",
            "taskmanager.memory.jvm-overhead.min: 128m",
            "taskmanager.memory.jvm-overhead.max: 128m",
            "taskmanager.memory.managed.size: 0m",
            "taskmanager.memory.network.min: 32m",
            "taskmanager.memory.network.max: 32m",
            "io.tmp.dirs: " + work,
            "heartbeat.interval: 1000",
            "heartbeat.timeout: 15000",
            "restart-strategy.type: fixed-delay",
            "restart-strategy.fixed-delay.attempts: 30",
            "restart-strategy.fixed-delay.delay: 1 s",
            "execution.checkpointing.storage: filesystem",
            "execution.checkpointing.dir: " + checkpoints.toUri(),
            "classloader.resolve-order: parent-first",
            ""));
  }

  static List<String> java(String heap, Class<?> main, String... args) {
    return java(heap, main.getName(), args);
  }

  private static List<String> java(String heap, String main, String... args) {
    var command =
        new ArrayList<>(
            List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "@jvm.args",
                "-XX:+UseSerialGC",
                "-Xmx" + heap,
                "-cp",
                System.getProperty("java.class.path"),
                main));
    command.addAll(List.of(args));
    return command;
  }

  void startJobManager() throws Exception {
    jobs =
        new ProcessBuilder(
                java(
                    "320m",
                    "org.apache.flink.runtime.entrypoint.StandaloneSessionClusterEntrypoint",
                    "--configDir",
                    conf.toString()))
            .inheritIO()
            .start();
    await("job manager", () -> get("/overview").has("taskmanagers"));
  }

  void startTaskManager() throws Exception {
    tasks =
        new ProcessBuilder(
                java(
                    "640m",
                    "org.apache.flink.runtime.taskexecutor.TaskManagerRunner",
                    "--configDir",
                    conf.toString()))
            .inheritIO()
            .start();
  }

  void killTaskManager() throws InterruptedException {
    tasks.destroyForcibly().waitFor();
  }

  void killAll() throws InterruptedException {
    jobs.destroyForcibly();
    tasks.destroyForcibly();
    jobs.waitFor();
    tasks.waitFor();
  }

  /** Submits the stream from a separate client process, optionally from a retained checkpoint. */
  String submit(Path client, String topic, Path output, String policies, Path resume)
      throws Exception {
    // The classes are already on the class path of both processes, so ship one jar, not all.
    String jar =
        Path.of(Stream.class.getProtectionDomain().getCodeSource().getLocation().toURI())
            .toString();
    var args =
        new ArrayList<>(
            List.of(
                client.toString(),
                topic,
                output.toString(),
                policies,
                "recorded",
                "--flinkMaster=127.0.0.1:8081",
                "--attachedMode=false",
                "--checkpointingInterval=" + checkpointMillis,
                "--parallelism=2",
                "--filesToStage=" + jar));
    if (resume != null) args.add("--savepointPath=" + resume.toUri());
    Process submit =
        new ProcessBuilder(java("256m", Stream.class, args.toArray(String[]::new)))
            .inheritIO()
            .start();
    try {
      if (!submit.waitFor(PATIENCE.toSeconds(), TimeUnit.SECONDS) || submit.exitValue() != 0)
        throw new IllegalStateException("Flink job submission failed");
    } finally {
      submit.destroyForcibly();
    }
    String id = get("/jobs/overview").path("jobs").path(0).path("jid").asText();
    await("running job", () -> running(id));
    return id;
  }

  boolean running(String job) throws Exception {
    var vertices = get("/jobs/" + job).path("vertices");
    for (var vertex : vertices) if (!vertex.path("status").asText().equals("RUNNING")) return false;
    return !vertices.isEmpty();
  }

  JsonNode checkpoints(String job) throws Exception {
    return get("/jobs/" + job + "/checkpoints");
  }

  long completed(String job) throws Exception {
    return checkpoints(job).path("counts").path("completed").asLong();
  }

  long restored(String job) throws Exception {
    return checkpoints(job).path("latest").path("restored").path("id").asLong(-1);
  }

  Path retained(String job) throws IOException {
    return newestCheckpoint(checkpoints.resolve(job))
        .orElseThrow(() -> new IllegalStateException("No retained checkpoint"));
  }

  /** Newest completed checkpoint of one job that survived the loss of every process. */
  static Optional<Path> newestCheckpoint(Path job) throws IOException {
    try (var files = Files.walk(job, 2)) {
      return files
          .filter(p -> p.endsWith("_metadata"))
          .map(Path::getParent)
          .max(
              Comparator.comparingLong(
                  p -> Long.parseLong(p.getFileName().toString().substring("chk-".length()))));
    }
  }

  @FunctionalInterface
  interface Condition {
    boolean met() throws Exception;
  }

  static void await(String what, Condition condition) throws Exception {
    long deadline = System.nanoTime() + PATIENCE.toNanos();
    while (!condition.met()) {
      if (System.nanoTime() > deadline) throw new IllegalStateException("Timed out: " + what);
      Thread.sleep(50);
    }
  }

  private JsonNode get(String path) throws Exception {
    var request =
        HttpRequest.newBuilder(URI.create(REST + path)).timeout(Duration.ofSeconds(5)).build();
    try {
      var response = http.send(request, HttpResponse.BodyHandlers.ofString());
      return response.statusCode() == 200 ? json.readTree(response.body()) : json.missingNode();
    } catch (IOException e) {
      if (!jobs.isAlive()) throw new IllegalStateException("Flink job manager exited", e);
      return json.missingNode();
    }
  }

  @Override
  public void close() {
    if (tasks != null) tasks.destroyForcibly();
    if (jobs != null) jobs.destroyForcibly();
  }
}
