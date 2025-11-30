namespace NewRelicNumberServer;

public class NumberServerOptions
{
	public int ConcurrentClients { get; set; } = 5;
	public string LogFile { get; set; } = "numbers.log";
	public int ServerPort { get; set; } = 4000;
	public int StatusInterval { get; set; } = 10;

	public readonly static NumberServerOptions Default = new NumberServerOptions();

	public override string ToString() =>
		$"- Concurrent clients: {ConcurrentClients}{Environment.NewLine}- Log file: {LogFile}{Environment.NewLine}- Server port: {ServerPort}{Environment.NewLine}- Status interval: {StatusInterval}";
}