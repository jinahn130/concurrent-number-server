package com.newrelic.exercise;

import java.io.BufferedWriter;
import java.io.OutputStreamWriter;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Real-world stress test with actual 2M numbers requirement
 */
class RealWorldStressTest {

    private static final int TEST_PORT = 4570;
    private static final String TEST_LOG = "stress-test.log";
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
            serverThread.join(10000);
        }
        // DON'T delete log file - keep it for inspection
        // Files.deleteIfExists(Paths.get(TEST_LOG));
        System.out.println("Log file preserved at: " + TEST_LOG);
    }

    /**
     * THE BIG ONE: Actually test 2 million numbers in 10 seconds
     * Uses RANDOM numbers across the FULL 9-digit range (0-999,999,999)
     */
    @Test
    void testActual2MillionNumbersIn10Seconds() throws Exception {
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
        System.out.println("REAL WORLD STRESS TEST");
        System.out.println("Target: 2,000,000 RANDOM numbers in 10 seconds");
        System.out.println("Range: 0-999,999,999 (full 9-digit range)");
        System.out.println("Clients: " + numClients);
        System.out.println("Numbers per client: " + numbersPerClient);
        System.out.println("=================================================");

        long startTime = System.currentTimeMillis();

        // launch 5 clients that each send 400k RANDOM numbers
        // 2,000,000 total numbers ÷ 5 clients = 400,000 numbers per client 
        for (int clientId = 0; clientId < numClients; clientId++) {
            final int id = clientId;
            executor.submit(() -> {
                try {
                    startLatch.await();

                    // each client gets its own random seed for reproducibility
                    java.util.Random random = new java.util.Random(id * 12345L);

                    try (Socket socket = new Socket("localhost", TEST_PORT);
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

        assertTrue(completed, "all clients should complete within timeout");
        assertEquals(0, errorCount.get(), "should have no errors");
        assertEquals(targetNumbers, totalSent.get(), "should send all 2M numbers");

        // give server time to process and write everything
        System.out.println("Waiting for server to finish processing...");
        Thread.sleep(5000);

        // verify log file
        List<String> lines = Files.readAllLines(Paths.get(TEST_LOG));

        System.out.println("=================================================");
        System.out.println("VERIFICATION");
        System.out.printf("Numbers in log file: %,d%n", lines.size());
        System.out.println("=================================================");

        // verify ALL numbers in log file
        System.out.println("Validating ALL " + lines.size() + " numbers in log file...");
        int minNumber = Integer.MAX_VALUE;
        int maxNumber = Integer.MIN_VALUE;

        for (int i = 0; i < lines.size(); i++) {
            String line = lines.get(i);

            // check format
            if (line.length() != 9) {
                fail("Line " + i + " should be 9 digits, got " + line.length() + ": " + line);
            }
            if (!line.matches("\\d{9}")) {
                fail("Line " + i + " should be numeric, got: " + line);
            }

            // check range (0-999,999,999)
            int number = Integer.parseInt(line);
            if (number < 0 || number >= MAX_NUMBER) {
                fail("Number should be in range 0-999,999,999, got: " + number);
            }

            minNumber = Math.min(minNumber, number);
            maxNumber = Math.max(maxNumber, number);
        }

        // verify numbers are actually unique (no duplicates)
        long uniqueCount = lines.stream().distinct().count();
        assertEquals(lines.size(), uniqueCount, "all logged numbers should be unique (found duplicates!)");

        // display statistics
        System.out.println("=================================================");
        System.out.println("LOG FILE VALIDATION RESULTS");
        System.out.printf("Total numbers logged: %,d%n", lines.size());
        System.out.printf("All unique: %s%n", uniqueCount == lines.size() ? "✓ YES" : "✗ NO");
        System.out.printf("Min number: %09d (%,d)%n", minNumber, minNumber);
        System.out.printf("Max number: %09d (%,d)%n", maxNumber, maxNumber);
        System.out.printf("Range span: %,d%n", maxNumber - minNumber);
        System.out.println("✓ All numbers are valid 9-digit format");
        System.out.println("✓ All numbers in valid range (0-999,999,999)");
        System.out.println("✓ No duplicates found");
        System.out.println("=================================================");

        // calculate actual throughput
        double throughput = (targetNumbers * 1000.0) / sendDuration;
        double throughputPer10Sec = (targetNumbers * 10000.0) / sendDuration;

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

        // verify all numbers are valid 9-digit format
        for (int i = 0; i < Math.min(1000, lines.size()); i++) {
            String line = lines.get(i);
            assertEquals(9, line.length(), "line " + i + " should be 9 digits");
            assertTrue(line.matches("\\d{9}"), "line " + i + " should be numeric");
        }

        // requirement is 2M per 10 seconds
        assertTrue(sendDuration <= 10000,
                "should complete within 10 seconds (took " + (sendDuration/1000.0) + "s)");
    }

    /**
     * Test with duplicates included - more realistic scenario
     * Each client cycles through the same range, creating many duplicates
     */
    @Test
    void testActual2MillionNumbersWith50PercentDuplicates() throws Exception {
        int totalToSend = 2_000_000;
        int numClients = 5;
        int numbersPerClient = totalToSend / numClients; // 400k each
        int uniqueNumbers = numbersPerClient; // only 400k unique since all clients send same range

        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(numClients);
        AtomicInteger errorCount = new AtomicInteger(0);

        ExecutorService executor = Executors.newFixedThreadPool(numClients);

        System.out.println("=================================================");
        System.out.println("STRESS TEST WITH 80% DUPLICATES");
        System.out.println("Total numbers to send: 2,000,000");
        System.out.println("Unique numbers: 400,000");
        System.out.println("Duplicates: 1,600,000 (80%)");
        System.out.println("All 5 clients send same sequence 0-399,999");
        System.out.println("=================================================");

        long startTime = System.currentTimeMillis();

        for (int clientId = 0; clientId < numClients; clientId++) {
            final int id = clientId;
            executor.submit(() -> {
                try {
                    startLatch.await();

                    try (Socket socket = new Socket("localhost", TEST_PORT);
                         BufferedWriter writer = new BufferedWriter(
                                 new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII),
                                 65536)) {

                        for (int i = 0; i < numbersPerClient; i++) {
                            // cycle through unique range to create duplicates across all clients
                            // all clients send same sequence to create duplicates
                            int number = i % uniqueNumbers;
                            writer.write(String.format("%09d", number));
                            writer.write(System.lineSeparator());
                        }
                        writer.flush();

                        System.out.printf("Client %d: DONE%n", id);

                    } catch (Exception e) {
                        errorCount.incrementAndGet();
                        e.printStackTrace();
                    }
                } catch (Exception e) {
                    errorCount.incrementAndGet();
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown();
        boolean completed = doneLatch.await(120, TimeUnit.SECONDS);
        long duration = System.currentTimeMillis() - startTime;

        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS);

        assertTrue(completed, "all clients should complete");
        assertEquals(0, errorCount.get(), "should have no errors");

        // wait for processing
        Thread.sleep(5000);

        List<String> lines = Files.readAllLines(Paths.get(TEST_LOG));

        System.out.println("=================================================");
        System.out.printf("Duration: %.2f seconds%n", duration / 1000.0);
        System.out.printf("Throughput: %,.0f numbers/second%n", (totalToSend * 1000.0) / duration);
        System.out.printf("Unique numbers logged: %,d%n", lines.size());
        System.out.printf("Expected unique: %,d%n", uniqueNumbers);
        System.out.println("=================================================");

        // should have exactly the unique count
        assertEquals(uniqueNumbers, lines.size(), "should have correct unique count");

        assertTrue(duration <= 10000,
                "should handle 2M numbers (50% dups) within 10 seconds");
    }

    /**
     * Sustained load test - run for full 10 seconds continuously
     */
    @Test
    void testSustained10SecondLoad() throws Exception {
        int numClients = 5;
        CountDownLatch startLatch = new CountDownLatch(1);
        AtomicInteger totalSent = new AtomicInteger(0);
        AtomicInteger stopSending = new AtomicInteger(0); // 0 = keep going, 1 = stop

        ExecutorService executor = Executors.newFixedThreadPool(numClients);

        System.out.println("=================================================");
        System.out.println("SUSTAINED 10-SECOND LOAD TEST");
        System.out.println("Will send numbers continuously for 10 seconds");
        System.out.println("=================================================");

        long startTime = System.currentTimeMillis();

        // launch clients that send continuously
        for (int clientId = 0; clientId < numClients; clientId++) {
            final int id = clientId;
            executor.submit(() -> {
                try {
                    startLatch.await();

                    try (Socket socket = new Socket("localhost", TEST_PORT);
                         BufferedWriter writer = new BufferedWriter(
                                 new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII),
                                 65536)) {

                        int count = 0;
                        while (stopSending.get() == 0) {
                            int number = id * 10_000_000 + count;
                            writer.write(String.format("%09d", number % 1_000_000_000));
                            writer.write(System.lineSeparator());
                            count++;

                            if (count % 100000 == 0) {
                                writer.flush();
                            }
                        }
                        writer.flush();
                        totalSent.addAndGet(count);
                        System.out.printf("Client %d: sent %,d numbers%n", id, count);

                    } catch (Exception e) {
                        // expected when we stop
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });
        }

        startLatch.countDown();

        // run for exactly 10 seconds
        Thread.sleep(10000);
        stopSending.set(1);

        long duration = System.currentTimeMillis() - startTime;

        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS);

        int sent = totalSent.get();
        double throughput = (sent * 1000.0) / duration;

        System.out.println("=================================================");
        System.out.printf("Duration: %.2f seconds%n", duration / 1000.0);
        System.out.printf("Total sent: %,d numbers%n", sent);
        System.out.printf("Throughput: %,.0f numbers/second%n", throughput);
        System.out.printf("10-second rate: %,.0f numbers/10sec%n", (sent * 10000.0) / duration);
        System.out.println("=================================================");
        System.out.printf("Requirement: 2,000,000 numbers/10sec%n");
        System.out.printf("Actual: %,.0f numbers/10sec%n", (sent * 10000.0) / duration);
        System.out.println("=================================================");

        // should exceed 2M in 10 seconds
        assertTrue(sent >= 2_000_000,
                "should send at least 2M numbers in 10 seconds (sent " + sent + ")");
    }
}
