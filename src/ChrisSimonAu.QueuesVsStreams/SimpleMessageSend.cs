namespace ChrisSimonAu.QueuesVsStreams;

public class SimpleMessageSend
{
    [Theory]
    [ClassData(typeof(Brokers))]
    public async Task SendAndReceiveMessage(IBroker broker)
    {
        var to = "simple-message-send";

        var msgToSend = "Hello, World";

        await broker.SendMessage(to, msgToSend);

        var receivedMsg = await broker.WaitForMessage(to);

        Assert.Equal(msgToSend, receivedMsg);
    }
}
