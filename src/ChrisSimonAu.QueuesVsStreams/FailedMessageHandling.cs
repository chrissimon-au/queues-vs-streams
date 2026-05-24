namespace ChrisSimonAu.QueuesVsStreams;

using ChrisSimonAu.QueuesVsStreams.Brokers;
using Confluent.Kafka;

public class FailedMessageHandling
{
    [Theory]
    [ClassData(typeof(BrokerList))]
    public async Task PoisonMessageIsRequeuedAndSkipped(IBroker broker)
    {
        var to = $"poison-message-requeued-skipped";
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
            // Poising message isn't skipped, but blocks processing so we timeout
            await Assert.ThrowsAsync<TaskCanceledException>(async () => await completed.Task);
        }
    }

    [Theory]
    [ClassData(typeof(BrokerList))]
    public async Task MessageTemporaryFailureIsRetried(IBroker broker)
    {
        var to = $"message-failure-retried";
        var msgToSend = Guid.NewGuid().ToString();

        var completed = new TaskCompletionSource();
        var messageFailed = false;

        _ = Task.Delay(5000, TestContext.Current.CancellationToken)
            .ContinueWith(async _ => completed.SetCanceled());

        void handler(string msg)
        {
            if (!messageFailed && msg.Contains("error"))
            {
                messageFailed = true;
                throw new Exception("Error message received");
            }
            if (msg.Contains("final"))
            {
                completed.SetResult();
            }
        }

        await broker.CreateAsync(to, 1);
        await broker.StartHandlingMessagesAsync(to, handler);

        await broker.SendMessageAsync(to, $"1: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"2: error {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"3: final {Guid.NewGuid()}");

        await completed.Task;
    }

    [Theory]
    [ClassData(typeof(BrokerList))]
    public async Task RepeatedFailuresGoToDeadLetterQueue(IBroker broker)
    {
        var to = $"repeat-failures-dead-letter";
        var msgToSend = Guid.NewGuid().ToString();

        await broker.CreateAsync(to, 1, true);

        var dlqName = broker.DlqName(to);

        await broker.StartHandlingMessagesAsync(to, (msg) => throw new Exception($"Failing to handle {msg}"));

        var msg = Guid.NewGuid().ToString();

        await broker.SendMessageAsync(to, msg);

        var msgInDlq = await broker.WaitForFirstMessageAsync(dlqName, 15000);

        Assert.Equal(msgInDlq, msg);
    }
}