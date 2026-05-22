namespace ChrisSimonAu.QueuesVsStreams.Brokers;

public interface IBroker
{
    public Task SendMessageAsync(string to, string msg);

    public Task<string?> WaitForMessageAsync(string channel, int timeoutMs = 30000);

    public Task CreateAsync(string to, int partitionCount);

    public bool SupportsScaleOut { get; }
}

public static class BrokerName
{
    public static string Normalize(string name) => $"{TestRunId}-{name}";
}