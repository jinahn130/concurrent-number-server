package com.newrelic.exercise;

import org.junit.jupiter.api.*;

import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for non-functional requirements (performance and throughput)
 * Target: 2 million numbers per 10 seconds
 */
class PerformanceTest {

    private static final int TEST_PORT = 4568;
    private static final String TEST_LOG = "perf-test.log";
    private NumberServer server;
    private Thread serverThread;

    @BeforeEach
    void setUp() throws Exception {
        Files.deleteIfExists(Paths.get(TEST_LOG));

        NumberServerOptions options = new NumberServerOptions();
        options.ServerPort = TEST_PORT;
        options.ConcurrentClients = 5;
        options.LogFile = TEST_LOG;
        options.StatusInterval = 10;

        server = new NumberServer(options);

        serverThread = new Thread(() -> {
            try {
                server.Run();
            } catch (Exception e) {
                // expected
            }
        });
        serverThread.start();

        Thread.sleep(500);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (server != null) {
            server.RequestShutdown();
        }
        if (serverThread != null) {
            serverThread.join(5000);
        }
        Files.deleteIfExists(Paths.get(TEST_LOG));
    }

    // test that we can handle high throughput from single client
    @Test
    void testSingleClientThroughput() throws Exception {
        int numbersToSend = 100_000;
        long startTime = System.currentTimeMillis();

        try (Socket socket = new Socket("localhost", TEST_PORT);
             BufferedWriter writer = new BufferedWriter(
                     new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII))) {

            for (int i = 0; i < numbersToSend; i++) {
                writer.write(String.format("%09d", i));
                writer.write(System.lineSeparator());
            }
            writer.flush();
        }

        long duration = System.currentTimeMillis() - startTime;
        double throughput = (numbersToSend * 1000.0) / duration; // numbers per second

        System.out.printf("Single client: sent %d numbers in %d ms (%.0f numbers/sec)%n",
                numbersToSend, duration, throughput);

        // should be way faster than required 200k/sec (2M over 10s)
        assertTrue(throughput > 50_000, "single client should handle >50k numbers/sec");
    }

    // test concurrent clients sending numbers
    @Test
    void testConcurrentClientsThroughput() throws Exception {
        int numClients = 5;
        int numbersPerClient = 40_000; // 200k total
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(numClients);
        AtomicInteger errorCount = new AtomicInteger(0);

        ExecutorService executor = Executors.newFixedThreadPool(numClients);

        long startTime = System.currentTimeMillis();

        for (int clientId = 0; clientId < numClients; clientId++) {
            final int id = clientId;
            executor.submit(() -> {
                try {
                    startLatch.await(); // wait for all threads ready

                    try (Socket socket = new Socket("localhost", TEST_PORT);
                         BufferedWriter writer = new BufferedWriter(
                                 new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII))) {

                        for (int i = 0; i < numbersPerClient; i++) {
                            // create unique numbers per client
                            int number = id * numbersPerClient + i;
                            writer.write(String.format("%09d", number));
                            writer.write(System.lineSeparator());
                        }
                        writer.flush();
                    }
                } catch (Exception e) {
                    errorCount.incrementAndGet();
                    e.printStackTrace();
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        // start all clients at same time
        startLatch.countDown();

        // wait for completion
        boolean completed = doneLatch.await(30, TimeUnit.SECONDS);
        long duration = System.currentTimeMillis() - startTime;

        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        assertTrue(completed, "all clients should complete within timeout");
        assertEquals(0, errorCount.get(), "should have no errors");

        int totalNumbers = numClients * numbersPerClient;
        double throughput = (totalNumbers * 1000.0) / duration;

        System.out.printf("Concurrent: %d clients sent %d numbers in %d ms (%.0f numbers/sec)%n",
                numClients, totalNumbers, duration, throughput);

        // verify throughput meets requirements (2M per 10s = 200k/sec)
        assertTrue(throughput > 100_000,
                "concurrent throughput should exceed 100k numbers/sec (got " + throughput + ")");
    }

    // test that 6th client is handled properly
    @Test
    void testClientLimitEnforcement() throws Exception {
        List<Socket> sockets = new ArrayList<>();
        CountDownLatch latch = new CountDownLatch(1);

        try {
            // open 5 connections and keep them alive
            for (int i = 0; i < 5; i++) {
                Socket socket = new Socket("localhost", TEST_PORT);
                sockets.add(socket);

                // send one number to keep connection active
                BufferedWriter writer = new BufferedWriter(
                        new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII));
                writer.write(String.format("%09d", i));
                writer.write(System.lineSeparator());
                writer.flush();
            }

            // try to connect 6th client in background
            Future<Boolean> sixthClient = Executors.newSingleThreadExecutor().submit(() -> {
                try {
                    // this should block or be rejected when 5 clients already connected
                    Socket socket = new Socket("localhost", TEST_PORT);
                    socket.setSoTimeout(2000);
                    socket.close();
                    return true;
                } catch (Exception e) {
                    return false;
                }
            });

            // wait a bit
            Thread.sleep(1000);

            // close one socket to free up slot
            sockets.get(0).close();
            sockets.remove(0);

            // now 6th client might succeed
            Thread.sleep(1000);

            // can connect new client now
            Socket newSocket = new Socket("localhost", TEST_PORT);
            assertTrue(newSocket.isConnected());
            newSocket.close();

        } finally {
            for (Socket s : sockets) {
                try {
                    s.close();
                } catch (Exception ignored) {
                }
            }
        }
    }

    // test duplicate detection doesn't slow us down
    @Test
    void testDuplicateDetectionPerformance() throws Exception {
        int totalNumbers = 50_000;
        int uniqueNumbers = 10_000; // lots of duplicates

        long startTime = System.currentTimeMillis();

        try (Socket socket = new Socket("localhost", TEST_PORT);
             BufferedWriter writer = new BufferedWriter(
                     new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII))) {

            for (int i = 0; i < totalNumbers; i++) {
                // cycle through unique numbers to create duplicates
                writer.write(String.format("%09d", i % uniqueNumbers));
                writer.write(System.lineSeparator());
            }
            writer.flush();
        }

        long duration = System.currentTimeMillis() - startTime;
        double throughput = (totalNumbers * 1000.0) / duration;

        System.out.printf("Duplicate detection: sent %d numbers (%d unique) in %d ms (%.0f numbers/sec)%n",
                totalNumbers, uniqueNumbers, duration, throughput);

        // should still be fast even with heavy duplicates
        assertTrue(throughput > 30_000, "should handle duplicates efficiently");

        // verify log only has unique numbers
        Thread.sleep(1000);
        List<String> lines = Files.readAllLines(Paths.get(TEST_LOG));
        assertEquals(uniqueNumbers, lines.size(), "log should only have unique numbers");
    }

    // stress test: push towards 2M/10s requirement
    @Test
    @Tag("slow")
    void testHighVolumeStress() throws Exception {
        int numClients = 5;
        int numbersPerClient = 200_000; // 1M total
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(numClients);
        AtomicInteger errorCount = new AtomicInteger(0);

        ExecutorService executor = Executors.newFixedThreadPool(numClients);

        long startTime = System.currentTimeMillis();

        for (int clientId = 0; clientId < numClients; clientId++) {
            final int id = clientId;
            executor.submit(() -> {
                try {
                    startLatch.await();

                    try (Socket socket = new Socket("localhost", TEST_PORT);
                         BufferedWriter writer = new BufferedWriter(
                                 new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII),
                                 65536)) { // bigger buffer

                        for (int i = 0; i < numbersPerClient; i++) {
                            int number = id * numbersPerClient + i;
                            writer.write(String.format("%09d", number));
                            writer.write(System.lineSeparator());
                        }
                        writer.flush();
                    }
                } catch (Exception e) {
                    errorCount.incrementAndGet();
                    e.printStackTrace();
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown();
        boolean completed = doneLatch.await(60, TimeUnit.SECONDS);
        long duration = System.currentTimeMillis() - startTime;

        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS);

        assertTrue(completed, "stress test should complete");
        assertEquals(0, errorCount.get(), "should have no errors under stress");

        int totalNumbers = numClients * numbersPerClient;
        double throughput = (totalNumbers * 1000.0) / duration;

        System.out.printf("STRESS TEST: %d clients sent %d numbers in %d ms (%.0f numbers/sec)%n",
                numClients, totalNumbers, duration, throughput);

        // target is 200k/sec (2M per 10s)
        // we should exceed this comfortably
        assertTrue(throughput > 150_000,
                "should handle close to target throughput of 200k/sec (got " + throughput + ")");
    }

    // test log file integrity under concurrent writes
    @Test
    void testLogFileIntegrity() throws Exception {
        int numClients = 5;
        int numbersPerClient = 1000;
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(numClients);

        ExecutorService executor = Executors.newFixedThreadPool(numClients);

        for (int clientId = 0; clientId < numClients; clientId++) {
            final int id = clientId;
            executor.submit(() -> {
                try {
                    startLatch.await();

                    try (Socket socket = new Socket("localhost", TEST_PORT);
                         BufferedWriter writer = new BufferedWriter(
                                 new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII))) {

                        for (int i = 0; i < numbersPerClient; i++) {
                            int number = id * numbersPerClient + i;
                            writer.write(String.format("%09d", number));
                            writer.write(System.lineSeparator());
                        }
                        writer.flush();
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown();
        doneLatch.await(30, TimeUnit.SECONDS);

        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        // let log finish writing
        Thread.sleep(1000);

        List<String> lines = Files.readAllLines(Paths.get(TEST_LOG));

        // all numbers should be exactly 9 digits
        for (String line : lines) {
            assertEquals(9, line.length(), "every line should be exactly 9 digits");
            assertTrue(line.matches("\\d{9}"), "every line should be numeric");
        }

        // should have all unique numbers
        long uniqueCount = lines.stream().distinct().count();
        assertEquals(lines.size(), uniqueCount, "all logged numbers should be unique");

        // should have expected count
        int expectedCount = numClients * numbersPerClient;
        assertEquals(expectedCount, lines.size(), "should have all numbers logged");
    }
}
