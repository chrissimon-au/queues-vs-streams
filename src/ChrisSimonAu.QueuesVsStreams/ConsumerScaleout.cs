namespace ChrisSimonAu.QueuesVsStreams;

using ChrisSimonAu.QueuesVsStreams.Brokers;

public class ConsumerScaleOut
{
    private static void AssertReceivedMessageCount(IEnumerable<string?> msgs, string expectedMessage, int expectedMessageCount) =>
        Assert.Equal(expectedMessageCount, msgs.Count(m => m != null && m == expectedMessage));

    private static async Task<IEnumerable<string?>> SendMessageAndAttemptReceiveTwice(IBroker broker, string to, string msg)
    {
        await broker.SendMessageAsync(to, msg);

        var receivedMsg1Task = broker.WaitForMessageAsync(to, 1000);
        var receivedMsg2Task = broker.WaitForMessageAsync(to, 1000);

        return await Task.WhenAll(receivedMsg1Task, receivedMsg2Task);
    }

    [Theory]
    [ClassData(typeof(BrokerList))]
    public async Task ScaleoutConsumers(IBroker broker)
    {
        var to = $"consumer-scale-out";
        var msgToSend = Guid.NewGuid().ToString();

        var receivedMessages = await SendMessageAndAttemptReceiveTwice(broker, to, msgToSend);

        var expectedMessageCount =
            broker.SupportsScaleOut ? 1 : 2;

        AssertReceivedMessageCount(receivedMessages, msgToSend, expectedMessageCount);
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
}
