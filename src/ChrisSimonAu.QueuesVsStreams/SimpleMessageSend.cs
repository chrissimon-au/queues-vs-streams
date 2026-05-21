namespace ChrisSimonAu.QueuesVsStreams;

using ChrisSimonAu.QueuesVsStreams.Brokers;

public class SimpleMessageSend
{
    [Theory]
    [ClassData(typeof(BrokerList))]
    public async Task SendAndReceiveMessage(IBroker broker)
    {
        var to = "simple-message-send";

        var msgToSend = "Hello, World";

        await broker.SendMessage(to, msgToSend);

        var receivedMsg = await broker.WaitForMessage(to);

        Assert.Equal(msgToSend, receivedMsg);
    }
}
