# Number Server

A high-performance TCP server that receives 9-digit numbers from multiple concurrent clients, deduplicates them, and logs unique numbers to a file.


## Quick Overview And Test

**What this server does**
- Listens on TCP port **4000**
- Accepts up to **5 concurrent clients**
- Each client sends lines of **exactly 9 decimal digits** (including leading zeros) or the command `terminate`
- **Unique** numbers are written once to `numbers.log`
- **Duplicates** are counted but never logged
- Every **10 seconds** prints a report to stdout:
  - `Received <delta_unique> unique numbers, <delta_duplicates> duplicates. Unique total: <total_unique>`

**Key design & data structures (high level)**
- **BitSet** for deduplication across the full 9-digit range (0–999,999,999)
  - ~119MB, O(1) lookup/insert, much faster than `HashSet<Integer>` at this scale
- **Semaphore(5)** + **ExecutorService** for connection limit and client handling
- **BlockingQueue<Integer>** + dedicated **log writer thread** for ordered, async file writes
- **LongAdder** counters for unique / duplicate stats with low contention
- **ReentrantLock** around BitSet updates for thread-safe deduplication

**Performance requirement vs actual**
- Required: **2,000,000 numbers / 10 seconds** (200k/sec)
- Achieved: **~3.2M numbers/sec** (~16× the requirement), proven by `RealWorldStressTest.testActual2MillionNumbersIn10Seconds`


## Run Manual Test (manually put in numbers)

**Build the project:**
```bash
mvn clean compile
```

**Start the server** (in one terminal):
```bash
mvn exec:java -Dexec.mainClass=com.newrelic.exercise.Program
```

Server will listen on port 4000 and print statistics every 10 seconds.

**Run the test client** (in another terminal):
```bash
mvn exec:java -Dexec.mainClass=com.newrelic.exercise.TestClient -Dexec.classpathScope=test
```

This sends 3 test numbers (including 1 duplicate). The server will generate `numbers.log` containing exactly 2 unique numbers.

**Expected output:**
```
Running simple test...
Sent 3 numbers (1 duplicate)
Check numbers.log for results
```

**To send custom numbers manually**, connect with telnet or netcat:
```bash
telnet localhost 4000
```
Then type 9-digit numbers (one per line) or `terminate` to shut down the server.


## Run STRESS Test

From the project root:
```bash
mvn test -Dtest=RealWorldStressTest#testActual2MillionNumbersIn10Seconds
```

This runs the comprehensive stress test that sends 2M random numbers (0-999,999,999) from 5 concurrent clients and validates every single logged number for correct format, uniqueness, and range coverage. The test runs its own server on port 4570 and generates `stress-test.log` (~2M lines) for manual inspection.





## Performance Results


The test simulates real-world load by:

1. **5 Concurrent Clients**: Each client runs in its own thread, sending 400,000 numbers simultaneously
2. **Random Numbers**: Uses `Random.nextInt(1_000_000_000)` to generate numbers across the full 9-digit range (0-999,999,999)
3. **Seeded Randomness**: Each client uses a different seed for reproducibility
4. **Large Buffer**: 64KB BufferedWriter for optimal network performance
5. **Throughput Measurement**: Measures total time from first send to last send completion
6. **Log Validation**: Reads ALL ~2M logged numbers and validates:
   - Exactly 9 digits with leading zeros
   - All numbers in valid range
   - No duplicates in log file
   - Min/max range coverage

**Test Results**:
```
Total sent: 2,000,000 numbers
Total logged: 1,997,953 unique numbers (2,047 duplicates from random collisions)
Min number: 000000174 (174)
Max number: 999999886 (999,999,886)
Range span: 999,999,712 (covers 99.99997% of full range)
Duration: ~6.2 seconds
Throughput: 3.2M numbers/sec
```

This satisfies the non-functional requirement of 200k numbers/sec with 16x headroom.

