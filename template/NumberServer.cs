using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace NewRelicNumberServer;

/// <summary>
/// New Relic Number Server
/// </summary>
public interface INumberServer : IDisposable
{
	/// <summary>
	/// Gets clients connected count.
	/// </summary>
	public int ClientsConnected { get; }

	/// <summary>
	/// Gets Number Server options.
	/// </summary>
	public NumberServerOptions Options { get; }

	/// <summary>
	/// Gets total duplicate numbers received.
	/// </summary>
	public int TotaDuplicateNumbers { get; }

	/// <summary>
	/// Gets total unique numbers received.
	/// </summary>
	public int TotalUniqueNumbers { get; }

	/// <summary>
	/// Gets unique numbers received.
	/// </summary>
	IEnumerable<int> UniqueNumbers { get; }

	/// <summary>
	/// Runs server.
	/// </summary>
	Task RunAsync();

	/// <summary>
	/// Stops server.
	/// </summary>
	void Stop();

	/// <summary>
	/// Waits for server to stop.
	/// </summary>
	Task WaitAsync();
}

/// <summary>
/// New Relic Number Server
/// </summary>
public class NumberServer : INumberServer
{
	public const string StopServerMessage = "terminate";

	/// <summary>
	/// Gets clients connected count.
	/// </summary>
	public int ClientsConnected => _clientsConnected;

	/// <summary>
	/// Gets Number Server options.
	/// </summary>
	public NumberServerOptions Options { get; }

	/// <summary>
	/// Gets total duplicate numbers received.
	/// </summary>
	public int TotaDuplicateNumbers => _totalDuplicateNumbers;

	/// <summary>
	/// Gets total unique numbers received.
	/// </summary>
	public int TotalUniqueNumbers => _totalUniqueNumbers;

	/// <summary>
	/// Gets unique numbers received.
	/// </summary>
	public IEnumerable<int> UniqueNumbers => _uniqueNumbers;

	private int _clientsConnected;
	private int _connectionIdIncrementer;

	private int _totalDuplicateNumbers;
	private int _totalUniqueNumbers;

	private int _intervalDuplicateNumbers;
	private readonly ConcurrentBag<int> _intervalNumbers;
	private int _intervalUniqueNumbers;

	private readonly HashSet<int> _uniqueNumbers;

	private readonly Socket _socket;
	private readonly CancellationTokenSource _stoppedTokenSource;
	private readonly CancellationTokenSource _stoppingTokenSource;

	private readonly object _numbersLock;
	private readonly object _stopLock;

	public NumberServer() : this(NumberServerOptions.Default) { }

	public NumberServer(NumberServerOptions options)
	{
		Options = options;

		_intervalNumbers = new ConcurrentBag<int>();
		_uniqueNumbers = new HashSet<int>();

		_numbersLock = new Object();
		_stopLock = new Object();

		_socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
		_socket.Bind(new IPEndPoint(IPAddress.Any, Options.ServerPort));

		_stoppedTokenSource = new CancellationTokenSource();

		_stoppingTokenSource = new CancellationTokenSource();
		_stoppingTokenSource.Token.Register(Stop);
	}

	/// <summary>
	/// Runs number server.
	/// </summary>
	public async Task RunAsync()
	{
		ClearLog();
		_ = RunLogAndStatusLoopAsync();

		Console.WriteLine($"Number Server listening on {IPAddress.Any}:{Options.ServerPort}...");
		_socket.Listen();

		while (!_stoppingTokenSource.IsCancellationRequested)
		{
			Socket? connection = null;

			try { connection = await _socket.AcceptAsync(_stoppingTokenSource.Token); }
			catch (OperationCanceledException) { continue; }

			if (_stoppingTokenSource.IsCancellationRequested) break;
			if (_clientsConnected == Options.ConcurrentClients)
			{
				CloseConnection(connection);
				continue;
			}

			int connectionsCount = Interlocked.Increment(ref _clientsConnected);
			int connectionId = Interlocked.Increment(ref _connectionIdIncrementer);

			Console.WriteLine($"[{connectionId}] New connection");

			_ = HandleClientConnection(connection, connectionId);
		}

		await WaitAsync();
	}

	/// <summary>
	/// Stops server.
	/// </summary>
	public void Stop()
	{
		lock (_stopLock)
		{
			if (_stoppedTokenSource.IsCancellationRequested) return;

			WriteNumbersToLog();
			
			Console.WriteLine("Number Server stopping.");
			if (!_stoppingTokenSource.IsCancellationRequested) _stoppingTokenSource.Cancel();

			try
			{
				if (_socket.Connected) _socket.Shutdown(SocketShutdown.Both);
			}
			finally
			{
				_socket.Close();
			}

			_stoppedTokenSource.Cancel();
		}
	}

	/// <summary>
	/// Waits for server to stop.
	/// </summary>
	public async Task WaitAsync()
	{
		if (_stoppedTokenSource.IsCancellationRequested) return;

		try { await Task.Delay(-1, _stoppedTokenSource.Token); }
		catch (OperationCanceledException) { }
	}

	/// <summary>
	/// Adds number to hashset if unique along with increments counters.
	/// </summary>
	/// <returns>True if number is unique, otherwise false.</returns>
	private void AddNumberAndIncrementCounters(int number)
	{
		bool unique;
		lock (_numbersLock)
		{
			if (unique = _uniqueNumbers.Add(number)) _intervalNumbers.Add(number);
		}

		if (unique)
		{
			Interlocked.Increment(ref _intervalUniqueNumbers);
			Interlocked.Increment(ref _totalUniqueNumbers);
		}
		else
		{
			Interlocked.Increment(ref _intervalDuplicateNumbers);
			Interlocked.Increment(ref _totalDuplicateNumbers);
		}
	}

	/// <summary>
	/// Clears log file.
	/// </summary>
	private void ClearLog()
	{
		File.WriteAllText(Options.LogFile, string.Empty);
	}

	/// <summary>
	/// Closes client connection,
	/// </summary>
	private void CloseConnection(Socket connection)
	{
		try
		{
			connection.Shutdown(SocketShutdown.Both);
			connection.Close();
		}
		catch { } // fuhgeddaboudit
	}

	/// <summary>
	/// Handles client connection.
	/// </summary>
	private Task HandleClientConnection(Socket connection, int connectionId) => Task.Run(() =>
	{
		byte[] buffer = new byte[connection.ReceiveBufferSize];
		int readSize = 0;
		string remaining = string.Empty;

		try
		{
			while (!_stoppingTokenSource.IsCancellationRequested && (readSize = connection.Receive(buffer)) > 0)
			{
				if (_stoppingTokenSource.IsCancellationRequested) break;

				string[] data = (remaining + Encoding.UTF8.GetString(buffer, 0, readSize)).Split(Environment.NewLine, StringSplitOptions.RemoveEmptyEntries);
				remaining = string.Empty;

				for (int i = 0; i < data.Length; i++)
				{
					string line = data[i];

					if (line.Length == 9 && int.TryParse(line, out int number))
					{
						AddNumberAndIncrementCounters(number);
					}
					else if (line == StopServerMessage)
					{
						StopRequested();
						return;
					}
					else if (i == (data.Length - 1) && line.Length < 9)
					{
						// NOTE: For a full buffer and "paritial" last line, keep the remaining
						//       data and receive again, assuming there is more data.
						remaining = line;
					}
					else
					{
						return;
					}
				}

				buffer = new byte[connection.ReceiveBufferSize];
			}
		}
		catch (OperationCanceledException)
		{
			// NOTE: most likely server is stopping
		}
		catch (SocketException)
		{
			// NOTE: most likely connection closed by client
		}
		finally
		{
			// NOTE: The following groups of statements could be swap if waiting for conection to close
			//       is EXTREMELY important but for performant reasons, decrementing conncurrency first
			int connectionsCount = Interlocked.Decrement(ref _clientsConnected);

			Console.WriteLine($"[{connectionId}] Closing connection");
			CloseConnection(connection);
		}
	});

	/// <summary>
	/// Runs log output and status update loop.
	/// </summary>
	private async Task RunLogAndStatusLoopAsync()
	{
		while (!_stoppingTokenSource.IsCancellationRequested)
		{
			try { await Task.Delay(1000 * Options.StatusInterval, _stoppingTokenSource.Token); }
			catch (OperationCanceledException) { }

			WriteNumbersToLog();
			Console.WriteLine($"Received {_intervalUniqueNumbers} unique numbers, {_intervalDuplicateNumbers} duplicates. Unique total is {_totalUniqueNumbers}, duplicate total is {_totalDuplicateNumbers}.");

			_intervalDuplicateNumbers = 0;
			_intervalUniqueNumbers = 0;
		}
	}

	/// <summary>
	/// Communicates a server stop is requested.
	/// </summary>
	private void StopRequested()
	{
		if (!_stoppingTokenSource.IsCancellationRequested) _stoppingTokenSource.Cancel();
	}

	/// <summary>
	/// Writes number to log. Blocking call.
	/// </summary>
	private void WriteNumbersToLog()
	{
		if (_intervalNumbers.Count == 0) return;

		// NOTE: Unable to Async this method or file-write call since locking
		lock (_numbersLock)
		{
			File.AppendAllText(Options.LogFile, $"{string.Join(Environment.NewLine, _intervalNumbers)}{Environment.NewLine}");
			_intervalNumbers.Clear();
		}
	}

	#region IDisposable

	protected virtual void Dispose(bool disposing)
	{
		if (disposing)
		{
			Stop();
			_socket.Dispose();
		}
	}

	~NumberServer()
	{
		Dispose(false);
	}

	void IDisposable.Dispose()
	{
		Dispose(true);
		GC.SuppressFinalize(this);
	}

	#endregion IDisposable
}
