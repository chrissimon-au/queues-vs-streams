global using static ChrisSimonAu.QueuesVsStreams.Global;

[assembly: CaptureConsole]

namespace ChrisSimonAu.QueuesVsStreams;

public static class Global
{

    public const int DEFAULT_TIMEOUT_MS = 30000;

    public static readonly string TestRunId = DateTime.Now.Ticks.ToString();

    public static void Log(string msg)
    {
        Console.WriteLine($"{DateTime.Now:O}: {msg}");
    }
}