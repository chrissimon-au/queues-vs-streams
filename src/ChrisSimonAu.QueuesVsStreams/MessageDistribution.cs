namespace ChrisSimonAu.QueuesVsStreams;

using ChrisSimonAu.QueuesVsStreams.Brokers;

public class MessageDistribution
{
    [Theory]
    [ClassData(typeof(BrokerList))]
    public async Task SendAndReceiveMessageViaDistributor(IBroker broker)
    {
        var topic = $"simple-message-distribution";

        var node = broker.CreateNodeAsync($"{topic}-node-a");

        await node.Subscribe(topic);

        var evtMsg = Guid.NewGuid().ToString();

        await broker.PublishMessageAsync(topic, evtMsg);

        var receivedEvt = await node.WaitForFirstMessageAsync();

        Assert.Equal(evtMsg, receivedEvt);
    }
}
