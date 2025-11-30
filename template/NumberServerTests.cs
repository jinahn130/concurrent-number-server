using System.Diagnostics;

namespace NewRelicNumberServer.Tests;

public class NumberServerTests
{
	private readonly static Random _random = new Random(DateTime.Now.TimeOfDay.Milliseconds);

	[Fact]
	public async void RunAsync_ShouldReceiveFromFiveClients()
	{
		// arrange
		using INumberServer target = new NumberServer();

		int clientCount = target.Options.ConcurrentClients;
		int numbersPerClientCount = 5000000;
		int totalNumbers = clientCount * numbersPerClientCount;
		var clients = Enumerable.Range(1, clientCount).Select(x => new TestClient(target.Options.ServerPort, GenerateRandomNumbers(numbersPerClientCount))).ToArray();

		// act
		_ = target.RunAsync();

		Stopwatch stopwatch = Stopwatch.StartNew();
		var tasks = clients.Select(x => x.SendNumbers()).ToArray();
		Task.WaitAll(tasks);
		while (target.ClientsConnected > 0) await Task.Delay(10);
		stopwatch.Stop();

		await (new TestClient(target.Options.ServerPort)).SendStopAsync();
		await target.WaitAsync();

		Console.WriteLine($"{totalNumbers:n0} numbers sent by {clientCount} clients and received by server in {stopwatch.Elapsed}.");
		// Console.WriteLine($"TotaDuplicateNumbers:{target.TotaDuplicateNumbers:n0}, TotalUniqueNumbers:{target.TotalUniqueNumbers:n0}, UniqueNumbersCount:{target.UniqueNumbers.Count():n0}");

		// assert
		Assert.Equal(target.TotalUniqueNumbers, target.UniqueNumbers.Count());
		Assert.Equal(totalNumbers, target.TotaDuplicateNumbers + target.TotalUniqueNumbers);
	}

	[Fact]
	public async void RunAsync_ShouldDenyTooManyConcurrentClientConnections()
	{
		// arrange
		using INumberServer target = new NumberServer();

		int clientCount = target.Options.ConcurrentClients + 1;
		int numbersPerClientCount = 10000;
		int totalNumbers = clientCount * numbersPerClientCount;
		var clients = Enumerable.Range(1, clientCount).Select(x => new TestClient(target.Options.ServerPort, GenerateRandomNumbers(numbersPerClientCount))).ToArray();

		// act
		_ = target.RunAsync();

		var tasks = clients.Select(x => x.SendNumbers()).ToArray();
		Task.WaitAll(tasks);
		while (target.ClientsConnected > 0) await Task.Delay(10);

		await (new TestClient(target.Options.ServerPort)).SendStopAsync();
		await target.WaitAsync();

		// assert
		Assert.Equal(clientCount - target.Options.ConcurrentClients, tasks.Count(x => x.Result == false));
	}

	[Fact]
	public async void RunAsync_ShouldCreateLogOfUniqueNumbers()
	{
		// arrange
		using INumberServer target = new NumberServer();

		int clientCount = target.Options.ConcurrentClients;
		int numbersPerClientCount = 100000;
		int totalNumbers = clientCount * numbersPerClientCount;
		var clients = Enumerable.Range(1, clientCount).Select(x => new TestClient(target.Options.ServerPort, GenerateRandomNumbers(numbersPerClientCount))).ToArray();

		// act
		_ = target.RunAsync();

		var tasks = clients.Select(x => x.SendNumbers()).ToArray();
		Task.WaitAll(tasks);
		while (target.ClientsConnected > 0) await Task.Delay(10);

		await (new TestClient(target.Options.ServerPort)).SendStopAsync();
		await target.WaitAsync();

		// assert
		string[] logLines = File.ReadAllLines(target.Options.LogFile);

		Assert.Equal(target.UniqueNumbers.Count(), logLines.Length - 1); // NOTE: minus 1 to account for trailing newline in log file
	}

	private int[] GenerateRandomNumbers(int count) => Enumerable.Range(1, count).Select(x => Random(999999999)).ToArray();

	private int Random(int max) => _random.Next(1, max);
}
