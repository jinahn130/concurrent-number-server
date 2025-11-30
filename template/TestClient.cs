using System.Net;
using System.Net.Sockets;
using System.Text;

namespace NewRelicNumberServer.Tests;

public interface ITestClient : IDisposable
{
	Task<bool> SendNumbers();
	Task<bool> SendStopAsync();
}

public class TestClient : ITestClient
{
	private readonly int[] _numbers;
	private readonly int _serverPort;
	private readonly Socket _socket;

	public TestClient(int serverPort) : this(serverPort, Array.Empty<int>()) { }

	public TestClient(int serverPort, int[] numbers)
	{
		_numbers = numbers;
		_serverPort = serverPort;
		_socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
	}

	public Task<bool> SendNumbers() => Task.Run(() =>
	{
		_socket.Connect(new IPEndPoint(IPAddress.Any, _serverPort));

		try
		{
			for (int i = 0; i < _numbers.Length; i++)
			{
				if (!Send($"{_numbers[i]:000000000}")) return false;
			}

			return true;
		}
		finally
		{
			_socket.Disconnect(true);
		}
	});

	public async Task<bool> SendStopAsync()
	{
		await _socket.ConnectAsync(new IPEndPoint(IPAddress.Any, _serverPort));

		bool sent = await SendAsync(NumberServer.StopServerMessage);

		await _socket.DisconnectAsync(true);

		return sent;
	}

	private bool Send(object value)
	{
		try
		{
			_socket.Send(Encoding.UTF8.GetBytes($"{value}{Environment.NewLine}"));
			return true;
		}
		catch (SocketException) { return false; }
	}

	private async Task<bool> SendAsync(object value)
	{
		try
		{
			await _socket.SendAsync(Encoding.UTF8.GetBytes($"{value}{Environment.NewLine}"));
			return true;
		}
		catch (SocketException) { return false; }
	}

	#region IDisposable

	protected virtual void Dispose(bool disposing)
	{
		if (disposing)
		{
			_socket.Close();
			_socket.Dispose();
		}
	}

	~TestClient()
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