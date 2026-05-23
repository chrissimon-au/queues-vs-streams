namespace ChrisSimonAu.QueuesVsStreams.Brokers;


public interface IMessageHandler
{
    public Task Stop();
}

public interface IBroker
{
    public Task SendMessageAsync(string to, string msg);

    public Task<string?> WaitForFirstMessageAsync(string channel, int timeoutMs = DEFAULT_TIMEOUT_MS);

    public Task CreateAsync(string to, int partitionCount);

    public Task<IMessageHandler> StartHandlingMessagesAsync(string channel, Action<string> handler);

    public bool SupportsDynamicConsumers { get; }

    public int ExpectedWarmupTime { get; }
}

public static class BrokerName
{
    public static string Normalize(string name) => $"{TestRunId}-{name}";
}