namespace ChrisSimonAu.QueuesVsStreams;

using ChrisSimonAu.QueuesVsStreams.Brokers;

public class ConsumerScaleOut
{
    [Theory]
    [ClassData(typeof(BrokerList))]
    public async Task ScaleoutConsumers(IBroker broker)
    {
        var to = $"consumer-scale-out";

        var msgToSend = Guid.NewGuid().ToString();

        await broker.SendMessage(to, msgToSend);

        var receivedMsg1Task = broker.WaitForMessage(to, 5000);
        var receivedMsg2Task = broker.WaitForMessage(to, 5000);

        var receivedMessages = await Task.WhenAll(receivedMsg1Task, receivedMsg2Task);

        var receivedMsg1 = receivedMessages[0];
        var receivedMsg2 = receivedMessages[1];

        Assert.True(receivedMsg1 != null ^ receivedMsg2 != null);
        Assert.True(receivedMsg1 != null || receivedMsg2 != null);
    }
}
