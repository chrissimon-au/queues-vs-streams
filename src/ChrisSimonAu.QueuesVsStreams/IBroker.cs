namespace ChrisSimonAu.QueuesVsStreams;

public interface IBroker
{
    public Task SendMessage(string to, string msg);

    public Task<string> WaitForMessage(string channel);
}