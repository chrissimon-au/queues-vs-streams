global using static ChrisSimonAu.QueuesVsStreams.Global;
using System.Security.Cryptography;

[assembly: CaptureConsole]

namespace ChrisSimonAu.QueuesVsStreams;

public static class Global
{

    public const int DEFAULT_TIMEOUT_MS = 30000;

    public static readonly string TestRunId = DateTime.Now.Ticks.ToString();

    public static void Log(string msg)
    {
        Console.WriteLine($"{DateTime.Now:s}: {msg}");
    }

    private static async Task CancelAfterInternal<T>(this TaskCompletionSource<T> t, int delayMs)
    {
        await Task.Delay(delayMs);
        t.TrySetCanceled();
    }

    public static void CancelAfter<T>(this TaskCompletionSource<T> t, int delayMs)
    {
        var _ = t.CancelAfterInternal(delayMs);
    }

    private static async Task CancelAfterInternal(this TaskCompletionSource t, int delayMs)
    {
        await Task.Delay(delayMs);
        t.TrySetCanceled();
    }

    public static void CancelAfter(this TaskCompletionSource t, int delayMs)
    {
        var _ = t.CancelAfterInternal(delayMs);
    }
}