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

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for functional requirements 1-10
 */
class NumberServerTest {

    private static final int TEST_PORT = 4567;
    private static final String TEST_LOG = "test-numbers.log";
    private NumberServer server;
    private Thread serverThread;

    @BeforeEach
    void setUp() throws Exception {
        // clean up old log file
        Files.deleteIfExists(Paths.get(TEST_LOG));

        NumberServerOptions options = new NumberServerOptions();
        options.ServerPort = TEST_PORT;
        options.ConcurrentClients = 5;
        options.LogFile = TEST_LOG;
        options.StatusInterval = 10;

        server = new NumberServer(options);

        // start server in background
        serverThread = new Thread(() -> {
            try {
                server.Run();
            } catch (Exception e) {
                // expected during shutdown
            }
        });
        serverThread.start();

        // give server time to start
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
        // cleanup test log
        Files.deleteIfExists(Paths.get(TEST_LOG));
    }

    // Requirement 1: Accept TCP connections on port 4000
    @Test
    void testAcceptsConnectionOnConfiguredPort() throws Exception {
        try (Socket socket = new Socket("localhost", TEST_PORT)) {
            assertTrue(socket.isConnected(), "should accept connection on configured port");
        }
    }

    // Requirement 2: Support up to 5 concurrent clients
    @Test
    void testSupportsMaxConcurrentClients() throws Exception {
        List<Socket> sockets = new ArrayList<>();
        try {
            // connect 5 clients
            for (int i = 0; i < 5; i++) {
                Socket s = new Socket("localhost", TEST_PORT);
                sockets.add(s);
                assertTrue(s.isConnected(), "client " + i + " should connect");
            }

            // all 5 should be connected
            assertEquals(5, sockets.size());
        } finally {
            for (Socket s : sockets) {
                s.close();
            }
        }
    }

    // Requirement 3: Numbers must be 9 decimal digits with leading zeros
    @Test
    void testAcceptsValidNineDigitNumbers() throws Exception {
        try (Socket socket = new Socket("localhost", TEST_PORT);
             BufferedWriter writer = new BufferedWriter(
                     new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII))) {

            writer.write("000000001");
            writer.write(System.lineSeparator());
            writer.write("123456789");
            writer.write(System.lineSeparator());
            writer.flush();

            Thread.sleep(500);

            List<String> lines = Files.readAllLines(Paths.get(TEST_LOG));
            assertTrue(lines.contains("000000001"), "should accept 000000001");
            assertTrue(lines.contains("123456789"), "should accept 123456789");
        }
    }

    // Requirement 4: Terminate connection on invalid input
    @Test
    void testTerminatesConnectionOnInvalidInput() throws Exception {
        try (Socket socket = new Socket("localhost", TEST_PORT);
             BufferedWriter writer = new BufferedWriter(
                     new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII));
             BufferedReader reader = new BufferedReader(
                     new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII))) {

            // send invalid input (less than 9 digits)
            writer.write("12345");
            writer.write(System.lineSeparator());
            writer.flush();

            // connection should close
            Thread.sleep(500);
            assertEquals(-1, reader.read(), "connection should be closed after invalid input");
        }
    }

    @Test
    void testRejectsNonNumericInput() throws Exception {
        try (Socket socket = new Socket("localhost", TEST_PORT);
             BufferedWriter writer = new BufferedWriter(
                     new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII));
             BufferedReader reader = new BufferedReader(
                     new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII))) {

            // send non-numeric
            writer.write("abcdefghi");
            writer.write(System.lineSeparator());
            writer.flush();

            Thread.sleep(500);
            assertEquals(-1, reader.read(), "connection should be closed on non-numeric input");
        }
    }

    // Requirement 5: Write unique numbers to log file
    @Test
    void testWritesUniqueNumbersToLog() throws Exception {
        try (Socket socket = new Socket("localhost", TEST_PORT);
             BufferedWriter writer = new BufferedWriter(
                     new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII))) {

            writer.write("000000001");
            writer.write(System.lineSeparator());
            writer.write("000000002");
            writer.write(System.lineSeparator());
            writer.write("000000001"); // duplicate
            writer.write(System.lineSeparator());
            writer.flush();

            Thread.sleep(500);

            List<String> lines = Files.readAllLines(Paths.get(TEST_LOG));
            // should only have 2 unique numbers
            assertEquals(2, lines.size(), "should write only unique numbers");
            assertTrue(lines.contains("000000001"));
            assertTrue(lines.contains("000000002"));
        }
    }

    // Requirement 6: Duplicates not written to log
    @Test
    void testDuplicatesNotWritten() throws Exception {
        try (Socket socket = new Socket("localhost", TEST_PORT);
             BufferedWriter writer = new BufferedWriter(
                     new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII))) {

            // send same number 3 times
            for (int i = 0; i < 3; i++) {
                writer.write("999999999");
                writer.write(System.lineSeparator());
            }
            writer.flush();

            Thread.sleep(500);

            List<String> lines = Files.readAllLines(Paths.get(TEST_LOG));
            long count = lines.stream().filter(l -> l.equals("999999999")).count();
            assertEquals(1, count, "duplicate should only appear once in log");
        }
    }

    // Requirement 7: Server terminates on "terminate" command
    @Test
    void testTerminateCommand() throws Exception {
        try (Socket socket = new Socket("localhost", TEST_PORT);
             BufferedWriter writer = new BufferedWriter(
                     new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII))) {

            writer.write("terminate");
            writer.write(System.lineSeparator());
            writer.flush();

            // server should shut down
            serverThread.join(3000);
            assertFalse(serverThread.isAlive(), "server should terminate on 'terminate' command");
        }
    }

    // Requirement 8: Report every 10 seconds (tested by checking output happens)
    @Test
    void testPeriodicReporting() throws Exception {
        // capture stdout
        ByteArrayOutputStream outContent = new ByteArrayOutputStream();
        PrintStream originalOut = System.out;
        System.setOut(new PrintStream(outContent));

        try {
            // wait for at least one report (10 seconds)
            Thread.sleep(11000);

            String output = outContent.toString();
            assertTrue(output.contains("Received"), "should output periodic reports");
            assertTrue(output.contains("unique"), "report should mention unique count");
            assertTrue(output.contains("duplicates"), "report should mention duplicates");
        } finally {
            System.setOut(originalOut);
        }
    }

    // Requirement 9: Numbers from all clients logged to single file
    @Test
    void testMultipleClientsWriteToSameLog() throws Exception {
        List<Socket> sockets = new ArrayList<>();
        try {
            // connect 3 clients and each send a unique number
            for (int i = 1; i <= 3; i++) {
                Socket socket = new Socket("localhost", TEST_PORT);
                sockets.add(socket);

                BufferedWriter writer = new BufferedWriter(
                        new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII));
                writer.write(String.format("00000000%d", i));
                writer.write(System.lineSeparator());
                writer.flush();
            }

            Thread.sleep(500);

            List<String> lines = Files.readAllLines(Paths.get(TEST_LOG));
            assertEquals(3, lines.size(), "should have 3 numbers from 3 clients");
            assertTrue(lines.contains("000000001"));
            assertTrue(lines.contains("000000002"));
            assertTrue(lines.contains("000000003"));
        } finally {
            for (Socket s : sockets) {
                s.close();
            }
        }
    }

    // Requirement 10: No external dependencies (verified by code review)
    // This is a structural requirement verified by checking pom.xml
    // We only use standard Java libraries for core functionality

    @Test
    void testLeadingZerosPreserved() throws Exception {
        try (Socket socket = new Socket("localhost", TEST_PORT);
             BufferedWriter writer = new BufferedWriter(
                     new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.US_ASCII))) {

            writer.write("000000001");
            writer.write(System.lineSeparator());
            writer.flush();

            Thread.sleep(500);

            List<String> lines = Files.readAllLines(Paths.get(TEST_LOG));
            assertEquals("000000001", lines.get(0), "leading zeros should be preserved");
        }
    }
}
