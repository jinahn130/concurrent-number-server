package com.newrelic.exercise;

import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.commons.lang3.StringUtils;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Main server that accepts TCP connections and logs unique numbers.
 * Handles up to 5 clients at once and reports stats every 10 seconds.
 */
public class NumberServer {
    public static final String StopServerMessage = "terminate";

    // using BitSet because we know all numbers are 0-999999999
    // takes about 119MB but way faster than HashSet for this
    private static final int MAX_NUMBER_EXCLUSIVE = 1_000_000_000;

    private final NumberServerOptions _options;

    private final AtomicBoolean _running = new AtomicBoolean(false);
    private final AtomicBoolean _shutdownRequested = new AtomicBoolean(false);

    private ServerSocket _listener;

    // track how many clients are connected
    public final AtomicInteger ClientsConnected = new AtomicInteger(0);
    public final int MaxConcurrentClients;
    private final Semaphore _clientSlots;  // limits to 5 concurrent connections

    private final ExecutorService _clientExecutor;
    private final ScheduledExecutorService _reportScheduler;
    private Thread _loggingThread;

    // need to track all sockets so we can close them on shutdown
    private final Set<Socket> _activeClientSockets =
            Collections.newSetFromMap(new ConcurrentHashMap<>());

    // BitSet to track which numbers we've seen before
    private final BitSet _seenNumbersBitSet = new BitSet(MAX_NUMBER_EXCLUSIVE);
    private final ReentrantLock _seenNumbersLock = new ReentrantLock();  // protect the BitSet

    // using LongAdder instead of AtomicLong because it's better when multiple threads updating
    private final LongAdder _totalUniqueNumbers = new LongAdder();
    private final LongAdder _totalDuplicateNumbers = new LongAdder();
    private final LongAdder _uniqueSinceLastReport = new LongAdder();
    private final LongAdder _duplicatesSinceLastReport = new LongAdder();

    // queue for passing numbers from client threads to the logging thread
    private final BlockingQueue<Integer> _logQueue = new LinkedBlockingQueue<>();

    public NumberServer(NumberServerOptions options) {
        this._options = options;
        this.MaxConcurrentClients = options.ConcurrentClients;
        this._clientSlots = new Semaphore(this.MaxConcurrentClients);

        this._clientExecutor = Executors.newFixedThreadPool(
                MaxConcurrentClients,
                new ThreadFactoryBuilder()
                        .setNameFormat("ClientHandler-%d")
                        .setDaemon(true)
                        .build());

        this._reportScheduler = Executors.newSingleThreadScheduledExecutor(
                new ThreadFactoryBuilder()
                        .setNameFormat("StatsReporter")
                        .setDaemon(true)
                        .build());
    }

    // main entry point - starts the server and blocks until shutdown
    public void Run() throws IOException {
        if (!_running.compareAndSet(false, true)) {
            throw new IllegalStateException("Server already running");
        }

        InitLogFile();
        StartLoggingThread();
        StartReporter();

        try (ServerSocket listener = new ServerSocket(_options.ServerPort)) {
            _listener = listener;

            while (_running.get()) {
                try {
                    // block here if we already have 5 clients
                    _clientSlots.acquireUninterruptibly();

                    Socket socket = listener.accept();
                    _activeClientSockets.add(socket);
                    ClientsConnected.incrementAndGet();

                    _clientExecutor.submit(new ClientHandler(socket, this));
                } catch (IOException acceptException) {
                    if (!_running.get()) {
                        // probably shutting down, listener.close() will throw this
                        break;
                    }
                    acceptException.printStackTrace(System.err);
                }
            }
        } finally {
            RequestShutdown();
        }
    }

    private void InitLogFile() throws IOException {
        Path logPath = Paths.get(_options.LogFile);
        // clear the file if it exists, create new one if not
        Files.writeString(
                logPath,
                "",
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING);
    }

    private void StartLoggingThread() {
        _loggingThread = new Thread(this::LoggingLoop, "LogWriter");
        _loggingThread.setDaemon(true);
        _loggingThread.start();
    }

    private void StartReporter() {
        // run every 10 seconds (or whatever StatusInterval is set to)
        _reportScheduler.scheduleAtFixedRate(
                this::ReportStats,
                _options.StatusInterval,
                _options.StatusInterval,
                TimeUnit.SECONDS);
    }

    // gets called from ClientHandler threads when they receive a number
    public void ProcessNumber(int value) {
        if (value < 0 || value >= MAX_NUMBER_EXCLUSIVE) {
            // shouldn't happen if ClientHandler validates correctly but just in case
            return;
        }

        boolean isNew;
        _seenNumbersLock.lock();
        try {
            // check if we've seen this number before
            if (!_seenNumbersBitSet.get(value)) {
                _seenNumbersBitSet.set(value);
                isNew = true;
            } else {
                isNew = false;
            }
        } finally {
            _seenNumbersLock.unlock();
        }

        if (isNew) {
            _totalUniqueNumbers.increment();
            _uniqueSinceLastReport.increment();
            _logQueue.offer(value);  // add to queue for logging thread to write
        } else {
            _totalDuplicateNumbers.increment();
            _duplicatesSinceLastReport.increment();
        }
    }

    // called by ClientHandler when client disconnects or errors out
    public void OnClientDisconnected(Socket socket) {
        _activeClientSockets.remove(socket);
        ClientsConnected.decrementAndGet();
        _clientSlots.release();  // free up slot for next client
        try {
            socket.close();
        } catch (IOException ignored) {
        }
    }

    // this gets called when someone sends "terminate"
    // need to shutdown cleanly and flush everything
    public void RequestShutdown() {
        if (!_shutdownRequested.compareAndSet(false, true)) {
            return; // already called, don't do it again
        }

        _running.set(false);

        // stop accepting new connections
        if (_listener != null && !_listener.isClosed()) {
            try {
                _listener.close();
            } catch (IOException ignored) {
            }
        }

        // kick out all connected clients
        for (Socket socket : new HashSet<>(_activeClientSockets)) {
            OnClientDisconnected(socket);
        }

        // shutdown thread pools
        _clientExecutor.shutdown();
        _reportScheduler.shutdown();

        MoreExecutors.shutdownAndAwaitTermination(_clientExecutor, 5, TimeUnit.SECONDS);
        MoreExecutors.shutdownAndAwaitTermination(_reportScheduler, 5, TimeUnit.SECONDS);

        // wait for logging thread to finish writing everything
        if (_loggingThread != null) {
            try {
                _loggingThread.join(5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        // print final stats before exiting
        ReportStats();
    }

    // runs on separate thread so disk writes don't slow down client processing
    private void LoggingLoop() {
        Path logPath = Paths.get(_options.LogFile);

        try (BufferedWriter writer = Files.newBufferedWriter(
                logPath,
                StandardCharsets.UTF_8,
                StandardOpenOption.APPEND,
                StandardOpenOption.CREATE)) {

            while (_running.get() || !_logQueue.isEmpty()) {
                Integer value = _logQueue.poll(500, TimeUnit.MILLISECONDS);
                if (value == null) {
                    // nothing in queue, flush to make sure everything's written
                    writer.flush();
                    continue;
                }

                // write with leading zeros preserved
                String line = String.format("%09d", value);
                writer.write(line);
                writer.write(System.lineSeparator());
                // flush after every write so we don't lose data if server crashes
                writer.flush();
            }

            writer.flush();
        } catch (IOException | InterruptedException e) {
            e.printStackTrace(System.err);
            Thread.currentThread().interrupt();
        }
    }

    // prints stats to console every 10 seconds
    private void ReportStats() {
        // sumThenReset is atomic so we get exact counts per interval
        long uniqueDelta = _uniqueSinceLastReport.sumThenReset();
        long duplicateDelta = _duplicatesSinceLastReport.sumThenReset();
        long totalUnique = _totalUniqueNumbers.sum();

        System.out.printf(
                "Received %d unique numbers, %d duplicates. Unique total: %d%n",
                uniqueDelta,
                duplicateDelta,
                totalUnique);
    }
}
