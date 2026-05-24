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

        var receivedEvt = await node.WaitForFirstMessagesAsync();

        Assert.Equal(evtMsg, receivedEvt.First());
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

        var nodeAReceived = nodeA.WaitForFirstMessagesAsync();
        var nodeBReceived = nodeB.WaitForFirstMessagesAsync();

        var receivedEvents = (await Task.WhenAll(nodeAReceived, nodeBReceived)).Select(r => r.First()).ToArray();

        Assert.Equal(2, receivedEvents.Length);
        Assert.Equal(evtMsg, receivedEvents[0]);
        Assert.Equal(evtMsg, receivedEvents[1]);
    }

    [Theory]
    [ClassData(typeof(BrokerList))]
    public async Task PublishMultipleEvents(IBroker broker)
    {
        var baseName = "publish-multiple-events";
        var topic1 = $"{baseName}-1";
        var topic2 = $"{baseName}-2";

        var node = broker.CreateNodeAsync($"{baseName}-node-a");

        await node.Subscribe(topic1);
        await node.Subscribe(topic2);

        var evtMsg1 = Guid.NewGuid().ToString();
        var evtMsg2 = Guid.NewGuid().ToString();

        await broker.PublishMessageAsync(topic1, evtMsg1);
        await broker.PublishMessageAsync(topic2, evtMsg2);

        var receivedEvents = (await node.WaitForFirstMessagesAsync(2)).ToList();

        var publishedEvents = new List<string?>() { evtMsg1, evtMsg2 };
        publishedEvents.Sort();
        receivedEvents.Sort();

        Assert.Equal(publishedEvents, receivedEvents);

    }
}
