namespace ChrisSimonAu.QueuesVsStreams.Brokers;

public interface INode
{
    Task Subscribe(string topic);
    Task<IEnumerable<string?>> WaitForFirstMessagesAsync(int numMessages = 1, int timeoutMs = DEFAULT_TIMEOUT_MS);
}
public interface IMessageHandler
{
    public Task Stop();
}

public interface IBroker
{
    Task SendMessageAsync(string destination, string msg);
    Task PublishMessageAsync(string topic, string msg);
    Task<string?> WaitForFirstMessageAsync(string destination, int timeoutMs = DEFAULT_TIMEOUT_MS);
    Task CreateAsync(string to, int partitionCount = 1, bool withDlq = false);
    Task<IMessageHandler> StartHandlingMessagesAsync(string destination, Action<string> handler);
    string DlqName(string to);
    INode CreateNodeAsync(string name);
    bool SupportsDynamicConsumers { get; }
    bool SupportsRequeuing { get; }
}

public static class BrokerName
{
    public static string Normalize(string name) => $"{TestRunId}-{name}";
}