namespace ChrisSimonAu.QueuesVsStreams.Brokers;

public interface IBroker
{
    public Task SendMessage(string to, string msg);

    public Task<string?> WaitForMessage(string channel, int timeoutMs = 30000);
}

public static class BrokerName
{
    public static string Normalize(string name) => $"{Global.TestRunId}-{name}";
}