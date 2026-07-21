package com.mapreduce;

import com.mapreduce.common.*;
import com.mapreduce.coordinator.Coordinator;
import com.mapreduce.worker.Worker;

import java.io.*;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.logging.ConsoleHandler;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * End-to-end Phase-1 integration test.
 *
 * Scenario
 * --------
 *  1. Start a Coordinator on an ephemeral port.
 *  2. Register three real Worker threads.
 *  3. Kill one worker abruptly (no heartbeat) after 1 s.
 *  4. Wait 8 s and assert that the dead worker appears in the re-queue list.
 *  5. Assert the two live workers are still ALIVE.
 */
public class Phase1IntegrationTest {

    private static final Logger log = Logger.getLogger(Phase1IntegrationTest.class.getName());

    // Use a non-default port so tests don't clash with a running coordinator.
    private static final int TEST_PORT = 9191;

    public static void main(String[] args) throws Exception {
        setupLogging();

        log.info("=== Phase-1 Integration Test ===");

        // ── 1. Start coordinator in a background thread ───────
        Coordinator coordinator = new Coordinator() {
            // Override to use test port
        };
        // We need a coordinator on TEST_PORT; start it directly via ServerSocket trick.
        CoordinatorRunner cRunner = new CoordinatorRunner(TEST_PORT);
        Thread cThread = new Thread(cRunner, "coordinator");
        cThread.setDaemon(true);
        cThread.start();
        Thread.sleep(500);   // let it bind

        // ── 2. Start three workers ────────────────────────────
        List<WorkerRunner> runners = new ArrayList<>();
        List<Thread>       threads = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            WorkerRunner wr = new WorkerRunner("localhost", TEST_PORT);
            runners.add(wr);
            Thread t = new Thread(wr, "worker-" + i);
            t.setDaemon(true);
            t.start();
            threads.add(t);
        }
        Thread.sleep(1_000);   // let all workers register
        assertWorkerCount(cRunner.coordinator, 3, "after registration");

        // ── 3. Kill worker-0 abruptly ─────────────────────────
        log.info(">>> Killing worker-0 abruptly (no heartbeat)…");
        runners.get(0).killSocket();

        // ── 4. Wait > 6 s dead-threshold ─────────────────────
        log.info("Waiting 8 s for dead-threshold to fire…");
        Thread.sleep(8_000);

        // ── 5. Assertions ─────────────────────────────────────
        assertWorkerCount(cRunner.coordinator, 2, "after worker-0 death");
        assertRequeued(cRunner.coordinator, 1, "dead worker re-queued");

        // Check the two live workers are still ALIVE
        cRunner.coordinator.getWorkers().values().forEach(info ->
                assertEqual(WorkerStatus.ALIVE, info.getStatus(), "live worker status"));

        log.info("=== ALL ASSERTIONS PASSED ✓ ===");
        System.exit(0);
    }

    // ── Coordinator runner ────────────────────────────────────

    static class CoordinatorRunner implements Runnable {
        final Coordinator coordinator;
        private final int port;
        volatile ServerSocketRef serverRef = new ServerSocketRef();

        CoordinatorRunner(int port) throws Exception {
            this.port = port;
            // Use a subclass trick: we share the actual Coordinator instance
            this.coordinator = makeCoordinator();
        }

        private Coordinator makeCoordinator() {
            return new Coordinator();
        }

        @Override public void run() {
            try {
                // Reflective start on custom port is avoided: use direct socket approach.
                startOnPort(coordinator, port);
            } catch (Exception e) {
                log.severe("Coordinator error: " + e.getMessage());
            }
        }
    }

    static class ServerSocketRef { java.net.ServerSocket socket; }

    /** Starts a coordinator bound to a custom port using a plain ServerSocket. */
    static void startOnPort(Coordinator coordinator, int port) throws Exception {
        java.lang.reflect.Field running = Coordinator.class.getDeclaredField("running");
        running.setAccessible(true);

        java.net.ServerSocket ss = new java.net.ServerSocket(port);
        log.info("Test coordinator bound on port " + port);

        ExecutorService pool = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r); t.setDaemon(true); return t;
        });

        // Start the heartbeat scheduler via reflection
        java.lang.reflect.Method hbCheck =
                Coordinator.class.getDeclaredMethod("heartbeatCheck");
        hbCheck.setAccessible(true);

        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "test-hb-monitor"); t.setDaemon(true); return t;
        });
        sched.scheduleAtFixedRate(() -> {
            try { hbCheck.invoke(coordinator); }
            catch (Exception e) { log.severe("hb check error: " + e); }
        }, 2, 2, TimeUnit.SECONDS);

        java.lang.reflect.Method hwc =
                Coordinator.class.getDeclaredMethod("handleWorkerConnection", Socket.class);
        hwc.setAccessible(true);

        while (!(boolean) running.get(coordinator)) { /* not stopped */ }

        // Actually, just enter the accept loop:
        while (true) {
            Socket client = ss.accept();
            pool.submit(() -> {
                try { hwc.invoke(coordinator, client); }
                catch (Exception e) { log.warning("Worker handler error: " + e); }
            });
        }
    }

    // ── Worker runner (wraps Worker, exposes socket kill) ─────

    static class WorkerRunner implements Runnable {
        private final String host;
        private final int    port;
        Worker worker;

        WorkerRunner(String host, int port) {
            this.host = host;
            this.port = port;
        }

        @Override public void run() {
            try {
                worker = new Worker(host, port);
                worker.start();
            } catch (Exception e) {
                log.info("Worker stopped: " + e.getMessage());
            }
        }

        void killSocket() {
            if (worker != null) {
                try {
                    java.lang.reflect.Field f = Worker.class.getDeclaredField("socket");
                    f.setAccessible(true);
                    Socket s = (Socket) f.get(worker);
                    if (s != null) s.close();
                } catch (Exception e) {
                    log.warning("Could not kill socket: " + e.getMessage());
                }
            }
        }
    }

    // ── Assertion helpers ─────────────────────────────────────

    static void assertWorkerCount(Coordinator c, int expected, String label) {
        int actual = c.getLiveWorkerCount();
        if (actual != expected) {
            fail("Expected " + expected + " live workers [" + label + "] but got " + actual);
        }
        log.info("✓ Worker count == " + expected + " [" + label + "]");
    }

    static void assertRequeued(Coordinator c, int minExpected, String label) {
        int actual = c.getReQueuedWorkers().size();
        if (actual < minExpected) {
            fail("Expected >= " + minExpected + " re-queued workers [" + label + "] but got " + actual);
        }
        log.info("✓ Re-queued workers >= " + minExpected + " [" + label + "]");
    }

    static <T> void assertEqual(T expected, T actual, String label) {
        if (!expected.equals(actual)) {
            fail("Expected " + expected + " [" + label + "] but got " + actual);
        }
        log.info("✓ " + label + " == " + expected);
    }

    static void fail(String msg) {
        log.severe("ASSERTION FAILED: " + msg);
        System.exit(1);
    }

    static void setupLogging() {
        Logger root = Logger.getLogger("");
        root.setLevel(Level.INFO);
        ConsoleHandler ch = new ConsoleHandler();
        ch.setLevel(Level.INFO);
        root.addHandler(ch);
    }
}
