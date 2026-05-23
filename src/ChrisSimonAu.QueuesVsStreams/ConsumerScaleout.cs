namespace ChrisSimonAu.QueuesVsStreams;

using ChrisSimonAu.QueuesVsStreams.Brokers;

public class ConsumerScaleOut
{

    private static Action<string> ReceiveMessageHandler(List<string> receivedMessages, int expectedMessageCount, TaskCompletionSource completedTask)
    {
        return (msg) =>
        {
            receivedMessages.Add(msg);
            if (receivedMessages.Count >= expectedMessageCount)
            {
                completedTask.SetResult();
            }
        };
    }

    [Theory]
    [ClassData(typeof(BrokerList))]
    public async Task ScaleoutConsumersPastPartitionCount(IBroker broker)
    {
        var to = $"consumer-scale-out-past-partition-count";
        var msgToSend = Guid.NewGuid().ToString();

        var expectedMessageCount = broker.SupportsDynamicConsumers ? 4 : 8;

        var receivedMessages = new List<string>();
        var completed = new TaskCompletionSource();
        _ = Task.Delay(10000, TestContext.Current.CancellationToken).ContinueWith(async _ => completed.SetCanceled());

        var handler = ReceiveMessageHandler(receivedMessages, expectedMessageCount, completed);

        // 2 consumers, 1 partition
        await broker.CreateAsync(to, 1);
        await broker.StartHandlingMessagesAsync(to, handler);
        await broker.StartHandlingMessagesAsync(to, handler);

        await broker.SendMessageAsync(to, $"D1: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"A2: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"D3: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"A4: {Guid.NewGuid()}");

        await completed.Task;

        Log($"Received {receivedMessages.Count} messages.");

        Assert.Equal(expectedMessageCount, receivedMessages.Count);
    }

    [Theory]
    [ClassData(typeof(BrokerList))]
    public async Task ScaleoutConsumersWithPartitions(IBroker broker)
    {
        var to = $"consumer-scale-out-with-partitions";
        var msgToSend = Guid.NewGuid().ToString();

        var receivedMessages = new List<string>();
        var expectedMessageCount = 4;

        var completed = new TaskCompletionSource();
        _ = Task.Delay(10000, TestContext.Current.CancellationToken).ContinueWith(async _ => completed.SetCanceled());

        var handler = ReceiveMessageHandler(receivedMessages, expectedMessageCount, completed);

        // 2 consumers, 2 partitions
        await broker.CreateAsync(to, 2);
        var handler1 = await broker.StartHandlingMessagesAsync(to, handler);
        var handler2 = await broker.StartHandlingMessagesAsync(to, handler);

        await broker.SendMessageAsync(to, $"D1: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"A2: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"D3: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"A4: {Guid.NewGuid()}");

        await completed.Task;

        Log($"Received {receivedMessages.Count} messages.");

        Assert.Equal(expectedMessageCount, receivedMessages.Count);
    }

    [Theory]
    [ClassData(typeof(BrokerList))]
    public async Task OneHandlerFails(IBroker broker)
    {
        var to = $"partition-handler-fails";

        var receivedMessages = new List<string>();

        var expectedMessageCount = broker.SupportsDynamicConsumers ? 8 : 6;

        var completed = new TaskCompletionSource();
        _ = Task.Delay(10000, TestContext.Current.CancellationToken).ContinueWith(async _ => completed.SetCanceled());

        var handler = ReceiveMessageHandler(receivedMessages, expectedMessageCount, completed);

        // 2 consumers, 2 partitions
        await broker.CreateAsync(to, 2);
        var handler1 = await broker.StartHandlingMessagesAsync(to, handler);
        var handler2 = await broker.StartHandlingMessagesAsync(to, handler);

        await broker.SendMessageAsync(to, $"D1: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"A2: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"D3: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"A4: {Guid.NewGuid()}");

        await handler2.Stop();

        await broker.SendMessageAsync(to, $"D5: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"A6: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"D7: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"A8: {Guid.NewGuid()}");

        await completed.Task;

        Log($"Received {receivedMessages.Count} messages.");

        Assert.Equal(expectedMessageCount, receivedMessages.Count);
    }
}