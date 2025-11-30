namespace NewRelicNumberServer;

internal class Program
{
	private static async Task Main(string[] args)
	{
		INumberServer server = new NumberServer();
		await server.RunAsync();
	}
}