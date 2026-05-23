namespace ChrisSimonAu.QueuesVsStreams;

using ChrisSimonAu.QueuesVsStreams.Brokers;

public class ConsumerScaleOut
{
    private static void AssertReceivedMessageCount(IEnumerable<string?> msgs, string expectedMessage, int expectedMessageCount) =>
        Assert.Equal(expectedMessageCount, msgs.Count(m => m != null && m == expectedMessage));

    private static async Task<IEnumerable<string?>> SendMessageAndAttemptReceiveTwice(IBroker broker, string to, string msg)
    {
        await broker.SendMessageAsync(to, msg);

        var receivedMsg1Task = broker.WaitForFirstMessageAsync(to, broker.ExpectedWarmupTime);
        var receivedMsg2Task = broker.WaitForFirstMessageAsync(to, broker.ExpectedWarmupTime);

        return await Task.WhenAll(receivedMsg1Task, receivedMsg2Task);
    }

    [Theory]
    [ClassData(typeof(BrokerList))]
    public async Task ScaleoutConsumersPastPartitionCount(IBroker broker)
    {
        var to = $"consumer-scale-out";
        var msgToSend = Guid.NewGuid().ToString();

        await broker.CreateAsync(to, 1);

        var receivedMessages = new List<string>();

        // 2 consumers, 1 partition
        var handler1 = await broker.StartHandlingMessagesAsync(to, receivedMessages.Add);
        var handler2 = await broker.StartHandlingMessagesAsync(to, receivedMessages.Add);

        await broker.SendMessageAsync(to, $"D1: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"A2: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"D3: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"A4: {Guid.NewGuid()}");

        await Task.Delay(broker.ExpectedWarmupTime, TestContext.Current.CancellationToken);

        var expectedMessageCount =
            broker.SupportsDynamicConsumers ? 4 : 8;

        Log($"Received {receivedMessages.Count} messages.");

        Assert.Equal(expectedMessageCount, receivedMessages.Count);
    }

    [Theory]
    [ClassData(typeof(BrokerList))]
    public async Task ScaleoutConsumersWithPartitions(IBroker broker)
    {
        var to = $"consumer-scale-out-with-partitions";

        await broker.CreateAsync(to, 2);

        var msgToSend = Guid.NewGuid().ToString();

        var receivedMessages = await SendMessageAndAttemptReceiveTwice(broker, to, msgToSend);

        AssertReceivedMessageCount(receivedMessages, msgToSend, 1);
    }

    [Theory]
    [ClassData(typeof(BrokerList))]
    public async Task OneHandlerFails(IBroker broker)
    {
        var to = $"partition-reader-fails";

        await broker.CreateAsync(to, 2);

        var receivedMessages = new List<string>();

        // 2 consumers, 2 partitions
        var handler1 = await broker.StartHandlingMessagesAsync(to, receivedMessages.Add);
        var handler2 = await broker.StartHandlingMessagesAsync(to, receivedMessages.Add);

        // Wait for consumer group leader/partition allocation
        await Task.Delay(broker.ExpectedWarmupTime, TestContext.Current.CancellationToken);

        await broker.SendMessageAsync(to, $"D1: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"A2: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"D3: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"A4: {Guid.NewGuid()}");

        await handler2.Stop();

        await broker.SendMessageAsync(to, $"D5: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"A6: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"D7: {Guid.NewGuid()}");
        await broker.SendMessageAsync(to, $"A8: {Guid.NewGuid()}");

        await Task.Delay(broker.ExpectedWarmupTime, TestContext.Current.CancellationToken);

        var expectedMessageCount =
            broker.SupportsDynamicConsumers ? 8 : 6;

        Log($"Received {receivedMessages.Count} messages.");

        Assert.Equal(expectedMessageCount, receivedMessages.Count);
    }
}