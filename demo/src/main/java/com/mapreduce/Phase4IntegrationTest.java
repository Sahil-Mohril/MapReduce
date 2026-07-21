package com.mapreduce;

import com.mapreduce.coordinator.Coordinator;
import com.mapreduce.worker.Worker;

import java.io.*;
import java.net.Socket;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.logging.*;
import java.util.stream.*;

/**
 * End-to-end Phase-4 integration test using classic Word Count.
 *
 * <h3>Scenario</h3>
 * <ol>
 *   <li>Generate a synthetic text file with a known, controlled vocabulary so
 *       the exact expected word counts can be computed independently and
 *       compared against the engine's output.</li>
 *   <li>Run the full pipeline: split -> map -> shuffle -> sort -> reduce.</li>
 *   <li>Wait for job completion ({@code awaitJobCompletion}), which fires once
 *       every reduce bucket reports success and the Coordinator prints its
 *       benchmark report and broadcasts SHUTDOWN.</li>
 *   <li>Read every {@code part-r-*} output file and reconstruct the final
 *       word-count map.</li>
 *   <li>Assert it exactly matches the independently-computed expected counts.</li>
 * </ol>
 *
 * <p>Like the Phase-1/2/3 test harnesses, this binds the Coordinator's accept
 * loop to a dedicated test port via reflection on {@code handleWorkerConnection},
 * since {@code Coordinator.COORDINATOR_PORT} is a fixed constant (9090) in the
 * production entry point.
 */
public class Phase4IntegrationTest {

    private static final Logger log = Logger.getLogger(Phase4IntegrationTest.class.getName());

    private static final int    TEST_PORT       = 9494;
    private static final long   SPLIT_BYTES     = 128 * 1024L;
    private static final int    NUM_REDUCERS    = 3;
    private static final int    NUM_WORKERS     = 3;
    private static final int    TIMEOUT_SECONDS = 90;
    private static final String MAPPER_CLASS    = "com.mapreduce.examples.WordCountMapper";
    private static final String REDUCER_CLASS   = "com.mapreduce.examples.WordCountReducer";

    public static void main(String[] args) throws Exception {
        setupLogging();
        log.info("=== Phase-4 Integration Test (Reduce & Aggregation, WordCount) ===");

        // ── 1. Generate test input with a known vocabulary ─────
        String[] words = {"alpha", "bravo", "charlie", "delta", "echo"};
        Map<String, Long> expectedCounts = new TreeMap<>();
        Path inputFile = generateInputFile(words, 600, expectedCounts);

        Path interDir = Files.createTempDirectory("mapreduce-intermediate");
        Path outDir   = Files.createTempDirectory("mapreduce-reduce-out");

        log.info("Input file  : " + inputFile + " (" + Files.size(inputFile) + " bytes)");
        log.info("Expected counts: " + expectedCounts);

        // ── 2. Create coordinator + load splits ───────────────
        Coordinator coordinator = new Coordinator();
        coordinator.setReducerClassName(REDUCER_CLASS);
        coordinator.loadSplits(inputFile.toString(), MAPPER_CLASS,
                SPLIT_BYTES, NUM_REDUCERS, interDir.toString());
        setReduceOutputDir(coordinator, outDir.toString());

        int expectedSplits = coordinator.getTaskQueue().getAllTasks().size();
        log.info("Splits created: " + expectedSplits);

        // ── 3. Start coordinator in background on TEST_PORT ────
        startCoordinatorInBackground(coordinator, TEST_PORT);
        Thread.sleep(400);

        // ── 4. Start workers ──────────────────────────────────
        for (int i = 0; i < NUM_WORKERS; i++) {
            startWorkerInBackground("localhost", TEST_PORT);
            Thread.sleep(150);
        }

        // ── 5. Wait for full job completion ────────────────────
        boolean completed = coordinator.awaitJobCompletion(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        if (!completed) {
            fail("Timeout waiting for job completion. Buckets done: "
                    + coordinator.getBucketsCompleted() + "/" + NUM_REDUCERS);
        }
        log.info(">>> Job reported complete by Coordinator <<<");

        // ── 6. Read final output and verify counts ─────────────
        Map<String, Long> actualCounts = readFinalOutput(outDir);
        log.info("Actual counts  : " + actualCounts);

        verifyCounts(expectedCounts, actualCounts);

        // ── 7. Sanity-check benchmark report fields ─────────────
        var report = coordinator.getBenchmarkReport();
        log.info(String.format("Benchmark: elapsedMs=%d networkBytes=%d mapRecords=%d reduceRecords=%d",
                report.getElapsedMs(), report.getTotalNetworkBytes(),
                report.getTotalMapRecords(), report.getTotalReduceRecords()));
        assert report.getElapsedMs() > 0 : "elapsed time should be positive";
        assert report.getTotalNetworkBytes() > 0 : "should have shuffled some bytes over the network";
        assert report.getTotalReduceRecords() == expectedCounts.size()
                : "reduce output record count should equal distinct word count";

        log.info("=== ALL ASSERTIONS PASSED ✓ ===");
        System.exit(0);
    }

    // ── Input generation with known expected counts ────────────

    private static Path generateInputFile(String[] vocab, int totalLines,
                                          Map<String, Long> expectedCounts) throws IOException {
        Path p = Files.createTempFile("mapreduce-wc-input-", ".txt");
        Random rng = new Random(99);

        for (String w : vocab) expectedCounts.put(w, 0L);

        try (BufferedWriter w = Files.newBufferedWriter(p)) {
            for (int i = 0; i < totalLines; i++) {
                int wordsInLine = 3 + rng.nextInt(8);
                StringBuilder sb = new StringBuilder();
                for (int j = 0; j < wordsInLine; j++) {
                    if (j > 0) sb.append(' ');
                    String word = vocab[rng.nextInt(vocab.length)];
                    sb.append(word);
                    expectedCounts.merge(word, 1L, Long::sum);
                }
                sb.append('\n');
                w.write(sb.toString());
            }
        }
        return p;
    }

    // ── Read every part-r-* file and merge into one count map ──

    private static Map<String, Long> readFinalOutput(Path outDir) throws IOException {
        Map<String, Long> result = new TreeMap<>();
        try (var files = Files.list(outDir)) {
            List<Path> partFiles = files
                    .filter(p -> p.getFileName().toString().startsWith("part-r-"))
                    .sorted()
                    .collect(Collectors.toList());

            log.info("Found " + partFiles.size() + " output part files: " + partFiles);
            assert !partFiles.isEmpty() : "Expected at least one part-r-* output file";

            for (Path pf : partFiles) {
                for (String line : Files.readAllLines(pf)) {
                    if (line.isBlank()) continue;
                    String[] parts = line.split("\t", 2);
                    if (parts.length != 2) continue;
                    result.put(parts[0], Long.parseLong(parts[1]));
                }
            }
        }
        return result;
    }

    private static void verifyCounts(Map<String, Long> expected, Map<String, Long> actual) {
        if (!expected.equals(actual)) {
            fail("Word counts MISMATCH.\nExpected: " + expected + "\nActual:   " + actual);
        }
        log.info("✓ Final word counts match expected counts exactly: " + actual.size() + " words verified");
    }

    // ── Coordinator background thread (test port via reflection) ─

    private static void startCoordinatorInBackground(Coordinator coordinator, int port) {
        Thread t = new Thread(() -> {
            try (java.net.ServerSocket ss = new java.net.ServerSocket(port)) {
                log.info("Test coordinator bound on port " + port);

                ExecutorService pool = Executors.newCachedThreadPool(r -> {
                    Thread th = new Thread(r); th.setDaemon(true); return th;
                });

                ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor(r -> {
                    Thread th = new Thread(r, "test-hb"); th.setDaemon(true); return th;
                });
                sched.scheduleAtFixedRate(coordinator::heartbeatCheck, 2, 2, TimeUnit.SECONDS);

                var handleConn = Coordinator.class.getDeclaredMethod(
                        "handleWorkerConnection", Socket.class);
                handleConn.setAccessible(true);

                while (!coordinator.isJobComplete()) {
                    ss.setSoTimeout(1000);
                    Socket client;
                    try {
                        client = ss.accept();
                    } catch (java.net.SocketTimeoutException e) {
                        continue;   // loop back and re-check isJobComplete()
                    }
                    pool.submit(() -> {
                        try {
                            handleConn.invoke(coordinator, client);
                        } catch (Exception e) {
                            log.warning("Worker handler error: " + e.getCause());
                        }
                    });
                }
                log.info("Test coordinator accept loop stopped (job complete).");
            } catch (Exception e) {
                log.severe("Coordinator thread error: " + e.getMessage());
            }
        }, "test-coordinator");
        t.setDaemon(true);
        t.start();
    }

    private static void setReduceOutputDir(Coordinator coordinator, String dir) throws Exception {
        var f = Coordinator.class.getDeclaredField("reduceOutputDir");
        f.setAccessible(true);
        f.set(coordinator, dir);
    }

    // ── Worker background thread ──────────────────────────────

    private static void startWorkerInBackground(String host, int port) {
        Thread t = new Thread(() -> {
            try { new Worker(host, port).start(); }
            catch (Exception e) { log.info("Worker exited: " + e.getMessage()); }
        }, "test-worker");
        t.setDaemon(true);
        t.start();
    }

    // ── Helpers ───────────────────────────────────────────────

    static void fail(String msg) {
        log.severe("ASSERTION FAILED: " + msg);
        System.exit(1);
    }

    static void setupLogging() {
        Logger root = Logger.getLogger("");
        root.setLevel(Level.INFO);
        if (root.getHandlers().length == 0) {
            ConsoleHandler ch = new ConsoleHandler();
            ch.setLevel(Level.INFO);
            root.addHandler(ch);
        }
    }
}
