package com.newrelic.exercise;

import java.io.BufferedWriter;
import java.io.OutputStreamWriter;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Manual stress test client that can be run against a live server
 *
 * Usage:
 *   mvn exec:java -Dexec.mainClass=com.newrelic.exercise.TestClient -Dexec.classpathScope=test
 *
 * Make sure the server is already running on port 4000 before running this client.
 */
public class TestClient {

    public static void main(String[] args) throws Exception {
        String host = "localhost";
        int port = 4000; // must match server

        // check if we should run stress test
        boolean runStressTest = args.length > 0 && args[0].equals("--stress");

        if (runStressTest) {
            runStressTest(host, port);
        } else {
            runSimpleTest(host, port);
        }
    }

    /**
     * Simple test: send a few numbers to verify basic functionality
     */
    private static void runSimpleTest(String host, int port) throws Exception {
        System.out.println("Running simple test...");

        try (Socket socket = new Socket(host, port);
             BufferedWriter writer = new BufferedWriter(
                     new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII))) {

            // send some test numbers
            writer.write("000000001");
            writer.write(System.lineSeparator());
            writer.write("000000001"); // duplicate
            writer.write(System.lineSeparator());
            writer.write("123456789");
            writer.write(System.lineSeparator());

            writer.flush();

            System.out.println("Sent 3 numbers (1 duplicate)");
            System.out.println("Check numbers.log for results");
        }
    }

    /**
     * Stress test: send 2M random numbers from 5 concurrent clients
     * This proves the server can handle the requirement of 2M numbers per 10 seconds
     */
    private static void runStressTest(String host, int port) throws Exception {
        int targetNumbers = 2_000_000;
        int numClients = 5;
        int numbersPerClient = targetNumbers / numClients; // 400k per client
        int MAX_NUMBER = 1_000_000_000; // 0-999,999,999

        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(numClients);
        AtomicInteger errorCount = new AtomicInteger(0);
        AtomicInteger totalSent = new AtomicInteger(0);

        ExecutorService executor = Executors.newFixedThreadPool(numClients);

        System.out.println("=================================================");
        System.out.println("STRESS TEST - MANUAL MODE");
        System.out.println("Target: 2,000,000 RANDOM numbers in 10 seconds");
        System.out.println("Range: 0-999,999,999 (full 9-digit range)");
        System.out.println("Clients: " + numClients);
        System.out.println("Numbers per client: " + numbersPerClient);
        System.out.println("=================================================");
        System.out.println("Make sure server is running on port " + port);
        System.out.println("=================================================");

        long startTime = System.currentTimeMillis();

        // launch 5 clients that each send 400k RANDOM numbers
        for (int clientId = 0; clientId < numClients; clientId++) {
            final int id = clientId;
            executor.submit(() -> {
                try {
                    startLatch.await();

                    // each client gets its own random seed for reproducibility
                    java.util.Random random = new java.util.Random(id * 12345L);

                    try (Socket socket = new Socket(host, port);
                         BufferedWriter writer = new BufferedWriter(
                                 new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII),
                                 65536)) { // 64KB buffer

                        for (int i = 0; i < numbersPerClient; i++) {
                            // generate random number in full 9-digit range
                            int number = random.nextInt(MAX_NUMBER);
                            writer.write(String.format("%09d", number));
                            writer.write(System.lineSeparator());

                            if (i % 100000 == 0 && i > 0) {
                                System.out.printf("Client %d: sent %d numbers...%n", id, i);
                            }
                        }
                        writer.flush();

                        int sent = numbersPerClient;
                        totalSent.addAndGet(sent);
                        System.out.printf("Client %d: DONE - sent %d numbers%n", id, sent);

                    } catch (Exception e) {
                        errorCount.incrementAndGet();
                        System.err.println("Client " + id + " ERROR: " + e.getMessage());
                        e.printStackTrace();
                    }
                } catch (Exception e) {
                    errorCount.incrementAndGet();
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        // start all clients simultaneously
        startLatch.countDown();

        // wait for completion
        boolean completed = doneLatch.await(120, TimeUnit.SECONDS);
        long sendDuration = System.currentTimeMillis() - startTime;

        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS);

        System.out.println("=================================================");
        System.out.printf("Send phase completed in %.2f seconds%n", sendDuration / 1000.0);
        System.out.printf("Total numbers sent: %,d%n", totalSent.get());
        System.out.printf("Errors: %d%n", errorCount.get());
        System.out.println("=================================================");

        if (!completed) {
            System.err.println("ERROR: Not all clients completed within timeout");
        } else if (errorCount.get() > 0) {
            System.err.println("ERROR: Some clients encountered errors");
        } else {
            // calculate throughput
            double throughput = (totalSent.get() * 1000.0) / sendDuration;
            double throughputPer10Sec = (totalSent.get() * 10000.0) / sendDuration;

            System.out.println("=================================================");
            System.out.println("PERFORMANCE RESULTS");
            System.out.printf("Send duration: %.2f seconds%n", sendDuration / 1000.0);
            System.out.printf("Throughput: %,.0f numbers/second%n", throughput);
            System.out.printf("10-second equivalent: %,.0f numbers/10sec%n", throughputPer10Sec);
            System.out.println("=================================================");
            System.out.printf("Requirement: 2,000,000 numbers/10sec%n");
            System.out.printf("Actual: %,.0f numbers/10sec%n", throughputPer10Sec);

            if (throughputPer10Sec >= 2_000_000) {
                System.out.println("✓ PASSED - Exceeds requirement!");
            } else {
                System.out.println("✗ FAILED - Below requirement");
            }
            System.out.println("=================================================");
            System.out.println();
            System.out.println("Check numbers.log to verify unique numbers were logged");
            System.out.println("Wait for server to finish processing before inspecting log");
        }
    }
}
