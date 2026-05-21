namespace ChrisSimonAu.QueuesVsStreams.Brokers;

public interface IBroker
{
    public Task SendMessage(string to, string msg);

    public Task<string> WaitForMessage(string channel);
}