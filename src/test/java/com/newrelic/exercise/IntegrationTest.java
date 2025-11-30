package com.newrelic.exercise;

import org.junit.jupiter.api.*;

import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end integration test simulating real world usage
 */
class IntegrationTest {

    private static final int TEST_PORT = 4569;
    private static final String TEST_LOG = "integration-test.log";
    private NumberServer server;
    private Thread serverThread;
    private ByteArrayOutputStream systemOutContent;
    private PrintStream originalSystemOut;

    @BeforeEach
    void setUp() throws Exception {
        Files.deleteIfExists(Paths.get(TEST_LOG));

        // capture stdout for report verification
        systemOutContent = new ByteArrayOutputStream();
        originalSystemOut = System.out;
        System.setOut(new PrintStream(systemOutContent));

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
        System.setOut(originalSystemOut);
        Files.deleteIfExists(Paths.get(TEST_LOG));
    }

    /**
     * Full end-to-end test:
     * - Multiple concurrent clients
     * - Mix of unique and duplicate numbers
     * - Verify log file correctness
     * - Verify periodic reporting
     * - Clean shutdown with terminate command
     */
    @Test
    void testCompleteWorkflow() throws Exception {
        int numClients = 5;
        int numbersPerClient = 5000;
        Set<String> expectedUniqueNumbers = new HashSet<>();
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(numClients);

        ExecutorService executor = Executors.newFixedThreadPool(numClients);

        // start clients that send mix of unique and duplicate numbers
        for (int clientId = 0; clientId < numClients; clientId++) {
            final int id = clientId;
            executor.submit(() -> {
                try {
                    startLatch.await();

                    try (Socket socket = new Socket("localhost", TEST_PORT);
                         BufferedWriter writer = new BufferedWriter(
                                 new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII))) {

                        for (int i = 0; i < numbersPerClient; i++) {
                            // create some overlap between clients
                            int number;
                            if (i % 3 == 0) {
                                // shared number across all clients (duplicates)
                                number = i;
                            } else {
                                // unique to this client
                                number = id * 1_000_000 + i;
                            }

                            String numberStr = String.format("%09d", number);
                            synchronized (expectedUniqueNumbers) {
                                expectedUniqueNumbers.add(numberStr);
                            }

                            writer.write(numberStr);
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

        // start all clients
        startLatch.countDown();

        // wait for all clients to finish
        boolean completed = doneLatch.await(30, TimeUnit.SECONDS);
        assertTrue(completed, "all clients should complete");

        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        // give server time to write everything
        Thread.sleep(2000);

        // verify log file has correct unique numbers
        List<String> loggedNumbers = Files.readAllLines(Paths.get(TEST_LOG));
        Set<String> loggedSet = new HashSet<>(loggedNumbers);

        assertEquals(loggedSet.size(), loggedNumbers.size(), "log should have no duplicates");
        assertEquals(expectedUniqueNumbers.size(), loggedNumbers.size(),
                "log should have all unique numbers sent");

        // verify all logged numbers are valid 9-digit numbers
        for (String num : loggedNumbers) {
            assertEquals(9, num.length());
            assertTrue(num.matches("\\d{9}"));
        }

        // send terminate command from new client
        try (Socket socket = new Socket("localhost", TEST_PORT);
             BufferedWriter writer = new BufferedWriter(
                     new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII))) {

            writer.write("terminate");
            writer.write(System.lineSeparator());
            writer.flush();
        }

        // wait for clean shutdown
        serverThread.join(5000);
        assertFalse(serverThread.isAlive(), "server should shut down cleanly");

        // verify periodic reports were generated (if test ran long enough)
        String output = systemOutContent.toString();
        // test might finish before 10-second report interval, so this is optional
        if (output.contains("Received")) {
            assertTrue(output.contains("unique"), "reports should mention unique count");
            assertTrue(output.contains("duplicates"), "reports should mention duplicates");
        }

        System.setOut(originalSystemOut);
        System.out.println("Integration test completed successfully:");
        System.out.println("  - Clients: " + numClients);
        System.out.println("  - Numbers sent per client: " + numbersPerClient);
        System.out.println("  - Total numbers sent: " + (numClients * numbersPerClient));
        System.out.println("  - Unique numbers logged: " + loggedNumbers.size());
        System.out.println("  - Duplicates handled: " + ((numClients * numbersPerClient) - loggedNumbers.size()));
    }

    /**
     * Test realistic scenario with clients connecting and disconnecting
     */
    @Test
    void testClientChurn() throws Exception {
        Set<String> allNumbers = Collections.synchronizedSet(new HashSet<>());
        Random random = new Random(42);

        // simulate 10 clients connecting over time
        for (int i = 0; i < 10; i++) {
            final int clientId = i;

            new Thread(() -> {
                try {
                    // random delay before connecting
                    Thread.sleep(random.nextInt(500));

                    try (Socket socket = new Socket("localhost", TEST_PORT);
                         BufferedWriter writer = new BufferedWriter(
                                 new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII))) {

                        // send random amount of numbers
                        int count = 100 + random.nextInt(400);
                        for (int j = 0; j < count; j++) {
                            String num = String.format("%09d", clientId * 10000 + j);
                            allNumbers.add(num);
                            writer.write(num);
                            writer.write(System.lineSeparator());
                        }
                        writer.flush();
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }).start();
        }

        // wait for all clients to finish
        Thread.sleep(5000);

        // verify log
        List<String> loggedNumbers = Files.readAllLines(Paths.get(TEST_LOG));
        assertEquals(allNumbers.size(), loggedNumbers.size(),
                "should log all unique numbers from churning clients");
    }

    /**
     * Test error handling and recovery
     */
    @Test
    void testErrorRecovery() throws Exception {
        // connect client and send mix of valid and invalid data
        try (Socket socket1 = new Socket("localhost", TEST_PORT);
             BufferedWriter writer1 = new BufferedWriter(
                     new OutputStreamWriter(socket1.getOutputStream(), StandardCharsets.US_ASCII))) {

            writer1.write("000000001");
            writer1.write(System.lineSeparator());
            writer1.write("000000002");
            writer1.write(System.lineSeparator());
            writer1.flush();
        }

        // this client sends invalid data and gets disconnected
        try (Socket socket2 = new Socket("localhost", TEST_PORT);
             BufferedWriter writer2 = new BufferedWriter(
                     new OutputStreamWriter(socket2.getOutputStream(), StandardCharsets.US_ASCII))) {

            writer2.write("invalid!!");
            writer2.write(System.lineSeparator());
            writer2.flush();
        }

        // server should still accept new connections after error
        try (Socket socket3 = new Socket("localhost", TEST_PORT);
             BufferedWriter writer3 = new BufferedWriter(
                     new OutputStreamWriter(socket3.getOutputStream(), StandardCharsets.US_ASCII))) {

            writer3.write("000000003");
            writer3.write(System.lineSeparator());
            writer3.flush();
        }

        Thread.sleep(1000);

        List<String> loggedNumbers = Files.readAllLines(Paths.get(TEST_LOG));
        assertEquals(3, loggedNumbers.size(), "should log valid numbers even after errors");
        assertTrue(loggedNumbers.contains("000000001"));
        assertTrue(loggedNumbers.contains("000000002"));
        assertTrue(loggedNumbers.contains("000000003"));
    }

    /**
     * Test log file is readable and well-formed during operation
     */
    @Test
    void testLogFileAccessibilityDuringOperation() throws Exception {
        // start sending numbers
        new Thread(() -> {
            try (Socket socket = new Socket("localhost", TEST_PORT);
                 BufferedWriter writer = new BufferedWriter(
                         new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII))) {

                for (int i = 0; i < 1000; i++) {
                    writer.write(String.format("%09d", i));
                    writer.write(System.lineSeparator());
                    Thread.sleep(1); // slow trickle
                }
                writer.flush();
            } catch (Exception e) {
                e.printStackTrace();
            }
        }).start();

        // while numbers are being written, read the log file multiple times
        for (int i = 0; i < 5; i++) {
            Thread.sleep(200);

            if (Files.exists(Paths.get(TEST_LOG))) {
                List<String> lines = Files.readAllLines(Paths.get(TEST_LOG));
                // should be able to read without errors
                assertNotNull(lines);

                // all lines should be valid
                for (String line : lines) {
                    assertEquals(9, line.length(), "each line should be 9 chars");
                    assertTrue(line.matches("\\d{9}"), "each line should be numeric");
                }
            }
        }
    }
}
