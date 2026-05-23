namespace ChrisSimonAu.QueuesVsStreams;

using System.Diagnostics.CodeAnalysis;
using System.Runtime.InteropServices;
using ChrisSimonAu.QueuesVsStreams.Brokers;

public class FailedMessageHandling
{
    [Theory]
    [ClassData(typeof(BrokerList))]
    public async Task FailedMessageIsRequeued(IBroker broker)
    {
        var to = $"consumer-scale-out-past-partition-count";
        var msgToSend = Guid.NewGuid().ToString();

        var completed = new TaskCompletionSource();

        _ = Task.Delay(5000, TestContext.Current.CancellationToken)
            .ContinueWith(async _ => completed.SetCanceled());

        void handler(string msg)
        {
            if (msg.Contains("error"))
            {
                throw new Exception("Error message received");
            }
            if (msg.Contains("final"))
            {
                completed.SetResult();
            }
        }

        // 2 consumers, 1 partition
        await broker.CreateAsync(to, 1);
        await broker.StartHandlingMessagesAsync(to, handler);

        await broker.SendMessageAsync(to, $"1: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"2: error {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"3: final {Guid.NewGuid()}");

        if (broker.SupportsRequeuing)
        {
            await completed.Task;
        }
        else
        {
            await Assert.ThrowsAsync<TaskCanceledException>(async () => await completed.Task);
        }
    }
}