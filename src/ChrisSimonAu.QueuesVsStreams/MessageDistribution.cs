namespace ChrisSimonAu.QueuesVsStreams;

using ChrisSimonAu.QueuesVsStreams.Brokers;

public class MessageDistribution
{
    [Theory]
    [ClassData(typeof(BrokerList))]
    public async Task PublishEventSingleSubscriber(IBroker broker)
    {
        var topic = $"publish-single-subscriber";

        var node = broker.CreateNodeAsync($"{topic}-node-a");

        await node.Subscribe(topic);

        var evtMsg = Guid.NewGuid().ToString();

        await broker.PublishMessageAsync(topic, evtMsg);

        var receivedEvt = await node.WaitForFirstMessageAsync();

        Assert.Equal(evtMsg, receivedEvt);
    }

    [Theory]
    [ClassData(typeof(BrokerList))]
    public async Task PublishEventMultipleSubscribers(IBroker broker)
    {
        var topic = $"publish-multiple-subscribers";

        var nodeA = broker.CreateNodeAsync($"{topic}-node-a");
        var nodeB = broker.CreateNodeAsync($"{topic}-node-b");

        await nodeA.Subscribe(topic);
        await nodeB.Subscribe(topic);

        var evtMsg = Guid.NewGuid().ToString();

        await broker.PublishMessageAsync(topic, evtMsg);

        var nodeAReceived = nodeA.WaitForFirstMessageAsync();
        var nodeBReceived = nodeB.WaitForFirstMessageAsync();

        var receivedEvents = await Task.WhenAll(nodeAReceived, nodeBReceived);

        Assert.Equal(2, receivedEvents.Length);
        Assert.Equal(evtMsg, receivedEvents[0]);
        Assert.Equal(evtMsg, receivedEvents[1]);
    }
}
