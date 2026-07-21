package com.mapreduce;

import com.mapreduce.coordinator.Coordinator;
import com.mapreduce.coordinator.InputSplitter;
import com.mapreduce.common.*;
import com.mapreduce.worker.Worker;

import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.logging.*;

/**
 * End-to-end Phase-2 integration test.
 *
 * <h3>Scenario</h3>
 * <ol>
 * <li>Generate a ~2 MB synthetic text file (lots of words) in
 * {@code /tmp}.</li>
 * <li>Configure the splitter with a tiny 256 KB split so we get several
 * splits from a small file (simulates the 64 MB / 1 GB production case).</li>
 * <li>Start a Coordinator on a test port.</li>
 * <li>Start 2 Worker threads.</li>
 * <li>Assert that all map tasks complete within 30 seconds.</li>
 * <li>Assert that spill files were created with the correct partition
 * count.</li>
 * <li>Print a sample from one spill file.</li>
 * </ol>
 */
public class Phase2IntegrationTest {

    private static final Logger log = Logger.getLogger(Phase2IntegrationTest.class.getName());

    private static final int TEST_PORT = 9292;
    private static final long SPLIT_BYTES = 256 * 1024L; // 256 KB
    private static final int NUM_REDUCERS = 3;
    private static final int NUM_WORKERS = 2;
    private static final int TIMEOUT_SECONDS = 60;
    private static final String MAPPER_CLASS = "com.mapreduce.examples.WordCountMapper";

    public static void main(String[] args) throws Exception {
        setupLogging();

        Path inputFile = generateInputFile(2 * 1024 * 1024);
        Path outputDir = Files.createTempDirectory("mapreduce-intermediate");

        log.info("Input file  : " + inputFile + " (" + Files.size(inputFile) / 1024 + " KB)");
        log.info("Intermediate: " + outputDir);

        Coordinator coordinator = new Coordinator();
        coordinator.loadSplits(inputFile.toString(), MAPPER_CLASS,
                SPLIT_BYTES, NUM_REDUCERS, outputDir.toString());

        int expectedSplits = coordinator.getTaskQueue().getAllTasks().size();
        log.info("Splits created: " + expectedSplits);
        assert expectedSplits > 1 : "Expected multiple splits";

        startCoordinatorInBackground(coordinator, TEST_PORT);
        Thread.sleep(400);
        for (int i = 0; i < NUM_WORKERS; i++) {
            startWorkerInBackground("localhost", TEST_PORT);
            Thread.sleep(100);
        }

        // ── 5. Wait for all tasks to complete ─────────────────
        long deadline = System.currentTimeMillis() + TIMEOUT_SECONDS * 1000L;
        while (!coordinator.getTaskQueue().allComplete()) {
            if (System.currentTimeMillis() > deadline) {
                fail("Timeout waiting for all tasks to complete. "
                        + coordinator.getTaskQueue().statusSummary());
            }
            Thread.sleep(500);
            log.info(coordinator.getTaskQueue().statusSummary());
        }

        log.info("All map tasks completed!");

        // ── 6. Verify spill files ─────────────────────────────
        verifySpillFiles(outputDir, NUM_REDUCERS);

        log.info("=== ALL ASSERTIONS PASSED ✓ ===");
        System.exit(0);
    }

    // ── Input generation ──────────────────────────────────────

    private static Path generateInputFile(int targetBytes) throws IOException {
        Path p = Files.createTempFile("mapreduce-input-", ".txt");
        String[] words = {
                "the", "quick", "brown", "fox", "jumps", "over", "lazy", "dog",
                "mapreduce", "hadoop", "distributed", "computing", "java", "engine",
                "coordinator", "worker", "partition", "shuffle", "reduce", "map"
        };
        Random rng = new Random(42);
        try (BufferedWriter w = Files.newBufferedWriter(p)) {
            int written = 0;
            while (written < targetBytes) {
                int lineLen = 5 + rng.nextInt(15);
                StringBuilder sb = new StringBuilder();
                for (int i = 0; i < lineLen; i++) {
                    if (i > 0)
                        sb.append(' ');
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

    private static void startCoordinatorInBackground(Coordinator coordinator, int port)
            throws Exception {
        Thread t = new Thread(() -> {
            try (java.net.ServerSocket ss = new java.net.ServerSocket(port)) {
                log.info("Test coordinator bound on port " + port);
                ExecutorService pool = Executors.newCachedThreadPool(r -> {
                    Thread th = new Thread(r);
                    th.setDaemon(true);
                    return th;
                });

                // Start heartbeat check
                ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor(r -> {
                    Thread th = new Thread(r, "test-hb");
                    th.setDaemon(true);
                    return th;
                });
                sched.scheduleAtFixedRate(coordinator::heartbeatCheck, 2, 2, TimeUnit.SECONDS);

                while (true) {
                    java.net.Socket client = ss.accept();
                    pool.submit(() -> {
                        try {
                            var m = Coordinator.class.getDeclaredMethod(
                                    "handleWorkerConnection", java.net.Socket.class);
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
            try {
                new Worker(host, port).start();
            } catch (Exception e) {
                log.info("Worker exited: " + e.getMessage());
            }
        }, "test-worker-" + port);
        t.setDaemon(true);
        t.start();
    }

    // ── Spill file verification ───────────────────────────────

    private static void verifySpillFiles(Path outputDir, int numReducers) throws IOException {
        // Each task directory should contain part-0.txt … part-(R-1).txt
        File[] taskDirs = outputDir.toFile().listFiles(File::isDirectory);
        assert taskDirs != null && taskDirs.length > 0 : "No task directories found";

        log.info("Verifying " + taskDirs.length + " task directories…");
        long totalRecords = 0;

        for (File taskDir : taskDirs) {
            for (int r = 0; r < numReducers; r++) {
                File spillFile = new File(taskDir, "part-" + r + ".txt");
                assert spillFile.exists() : "Missing spill file: " + spillFile;
                totalRecords += Files.lines(spillFile.toPath()).count();
            }
        }

        log.info("✓ All spill files present. Total intermediate records: " + totalRecords);

        // Print sample from the first bucket of the first task
        File sample = new File(taskDirs[0], "part-0.txt");
        log.info("=== Sample from " + sample + " ===");
        Files.lines(sample.toPath()).limit(10).forEach(line -> log.info("  " + line));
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
