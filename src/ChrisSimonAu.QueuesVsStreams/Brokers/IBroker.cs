namespace ChrisSimonAu.QueuesVsStreams.Brokers;


public interface IMessageHandler
{
    public Task Stop();
}

public interface IBroker
{
    Task SendMessageAsync(string to, string msg);
    Task<string?> WaitForFirstMessageAsync(string channel, int timeoutMs = DEFAULT_TIMEOUT_MS);
    Task CreateAsync(string to, int partitionCount = 1, bool withDlq = false);
    Task<IMessageHandler> StartHandlingMessagesAsync(string channel, Action<string> handler);
    string DlqName(string to);
    bool SupportsDynamicConsumers { get; }
    bool SupportsRequeuing { get; }
}

public static class BrokerName
{
    public static string Normalize(string name) => $"{TestRunId}-{name}";
}