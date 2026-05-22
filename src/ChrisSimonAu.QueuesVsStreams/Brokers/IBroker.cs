namespace ChrisSimonAu.QueuesVsStreams.Brokers;

public interface IMessageHandler
{
    public Task Stop();
}

public interface IBroker
{
    public Task SendMessageAsync(string to, string msg);

    public Task<string?> WaitForMessageAsync(string channel, int timeoutMs = 30000);

    public Task CreateAsync(string to, int partitionCount);

    public Task<IMessageHandler> StartHandlingMessagesAsync(string channel, Action<string> handler);

    public bool SupportsCompetingConsumer { get; }
}

public static class BrokerName
{
    public static string Normalize(string name) => $"{TestRunId}-{name}";
}