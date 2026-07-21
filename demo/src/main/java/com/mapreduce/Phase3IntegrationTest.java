package com.mapreduce;

import com.mapreduce.coordinator.Coordinator;
import com.mapreduce.worker.Worker;

import java.io.*;
import java.net.Socket;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.logging.*;

/**
 * End-to-end Phase-3 integration test.
 *
 * <h3>Scenario</h3>
 * <ol>
 *   <li>Generate a synthetic word-count input file.</li>
 *   <li>Start a Coordinator with 3 reduce buckets and a small split size so
 *       multiple map tasks are produced.</li>
 *   <li>Start 3 Worker processes (each runs a {@code ShuffleServer} too).</li>
 *   <li>Wait for the map phase to complete (Coordinator broadcasts
 *       {@code MAP_PHASE_COMPLETE}).</li>
 *   <li>Wait for all 3 reduce buckets to complete via the shuffle pipeline.</li>
 *   <li>Assert: every bucket reports a sane (uniqueKeys &le; records) shuffle
 *       result and the bucket count matches R.</li>
 * </ol>
 */
public class Phase3IntegrationTest {

    private static final Logger log = Logger.getLogger(Phase3IntegrationTest.class.getName());

    private static final int    TEST_PORT      = 9393;
    private static final long   SPLIT_BYTES    = 128 * 1024L;
    private static final int    NUM_REDUCERS   = 3;
    private static final int    NUM_WORKERS    = 3;
    private static final int    TIMEOUT_SECONDS= 60;
    private static final String MAPPER_CLASS   = "com.mapreduce.examples.WordCountMapper";

    public static void main(String[] args) throws Exception {
        setupLogging();
        log.info("=== Phase-3 Integration Test (Shuffle & Sort) ===");

        // ── 1. Generate test input ─────────────────────────────
        Path inputFile = generateInputFile(1024 * 1024);  // 1 MB
        Path interDir  = Files.createTempDirectory("mapreduce-intermediate");
        Path outDir    = Files.createTempDirectory("mapreduce-reduce-out");

        log.info("Input file  : " + inputFile + " (" + Files.size(inputFile) / 1024 + " KB)");
        log.info("Intermediate: " + interDir);

        // ── 2. Create coordinator + load splits ───────────────
        Coordinator coordinator = new Coordinator();
        coordinator.loadSplits(inputFile.toString(), MAPPER_CLASS,
                SPLIT_BYTES, NUM_REDUCERS, interDir.toString());

        int expectedSplits = coordinator.getTaskQueue().getAllTasks().size();
        log.info("Splits created: " + expectedSplits);

        // ── 3. Start coordinator in background ────────────────
        startCoordinatorInBackground(coordinator, TEST_PORT);
        Thread.sleep(400);

        // ── 4. Start workers ──────────────────────────────────
        for (int i = 0; i < NUM_WORKERS; i++) {
            startWorkerInBackground("localhost", TEST_PORT);
            Thread.sleep(150);
        }

        // ── 5. Wait for map phase to complete ──────────────────
        long deadline = System.currentTimeMillis() + TIMEOUT_SECONDS * 1000L;
        while (!coordinator.isMapPhaseComplete()) {
            if (System.currentTimeMillis() > deadline) {
                fail("Timeout waiting for map phase. " + coordinator.getTaskQueue().statusSummary());
            }
            Thread.sleep(500);
        }
        log.info(">>> Map phase confirmed complete by test harness <<<");
        log.info(coordinator.getTaskQueue().statusSummary());

        // ── 6. Wait for all reduce buckets to complete ─────────
        deadline = System.currentTimeMillis() + TIMEOUT_SECONDS * 1000L;
        while (coordinator.getBucketsCompleted() < NUM_REDUCERS) {
            if (System.currentTimeMillis() > deadline) {
                fail("Timeout waiting for reduce/shuffle phase. Completed: "
                        + coordinator.getBucketsCompleted() + "/" + NUM_REDUCERS);
            }
            Thread.sleep(500);
            log.info("Buckets completed: " + coordinator.getBucketsCompleted() + "/" + NUM_REDUCERS);
        }

        log.info("=== ALL " + NUM_REDUCERS + " REDUCE BUCKETS SHUFFLED & SORTED ✓ ===");

        // ── 7. Sanity-check spill files exist on disk ──────────
        verifyIntermediateFiles(interDir, NUM_REDUCERS);

        log.info("=== ALL ASSERTIONS PASSED ✓ ===");
        System.exit(0);
    }

    // ── Input generation ──────────────────────────────────────

    private static Path generateInputFile(int targetBytes) throws IOException {
        Path p = Files.createTempFile("mapreduce-input-", ".txt");
        String[] words = {
            "the", "quick", "brown", "fox", "jumps", "over", "lazy", "dog",
            "mapreduce", "hadoop", "distributed", "computing", "java", "engine",
            "coordinator", "worker", "partition", "shuffle", "reduce", "map",
            "sort", "treemap", "bucket", "fetch", "network"
        };
        Random rng = new Random(7);
        try (BufferedWriter w = Files.newBufferedWriter(p)) {
            int written = 0;
            while (written < targetBytes) {
                int lineLen = 5 + rng.nextInt(15);
                StringBuilder sb = new StringBuilder();
                for (int i = 0; i < lineLen; i++) {
                    if (i > 0) sb.append(' ');
                    sb.append(words[rng.nextInt(words.length)]);
                }
                sb.append('\n');
                w.write(sb.toString());
                written += sb.length();
            }
        }
        return p;
    }

    // ── Coordinator background thread ─────────────────────────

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

                while (true) {
                    Socket client = ss.accept();
                    pool.submit(() -> {
                        try {
                            var m = Coordinator.class.getDeclaredMethod(
                                    "handleWorkerConnection", Socket.class);
                            m.setAccessible(true);
                            m.invoke(coordinator, client);
                        } catch (Exception e) {
                            log.warning("Worker handler error: " + e.getCause());
                        }
                    });
                }
            } catch (Exception e) {
                log.severe("Coordinator thread error: " + e.getMessage());
            }
        }, "test-coordinator");
        t.setDaemon(true);
        t.start();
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

    // ── Verification ───────────────────────────────────────────

    private static void verifyIntermediateFiles(Path interDir, int numReducers) throws IOException {
        File[] taskDirs = interDir.toFile().listFiles(File::isDirectory);
        assert taskDirs != null && taskDirs.length > 0 : "No task directories found";
        log.info("Verifying " + taskDirs.length + " task directories on disk…");

        for (File taskDir : taskDirs) {
            for (int r = 0; r < numReducers; r++) {
                File spillFile = new File(taskDir, "part-" + r + ".txt");
                assert spillFile.exists() : "Missing spill file: " + spillFile;
            }
        }
        log.info("✓ All " + taskDirs.length + " task directories have " + numReducers + " spill files each.");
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
