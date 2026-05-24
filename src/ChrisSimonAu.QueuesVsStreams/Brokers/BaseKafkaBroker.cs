namespace ChrisSimonAu.QueuesVsStreams.Brokers;

using Confluent.Kafka;
using Confluent.Kafka.Admin;

public abstract class BaseKafkaBroker : IBroker
{
    private static readonly string KAFKA_BOOTSTRAP_SERVERS = $"localhost:{Environment.GetEnvironmentVariable("KAFKA_PORT")}";

    protected const string DEFAULT_GROUP_ID = "queues-vs-streams-default-group";
    protected int _partitionCount = 1;

    protected abstract string TopicPrefix { get; }

    public abstract bool SupportsDynamicConsumers { get; }

    public abstract int ExpectedWarmupTime { get; }

    public bool SupportsRequeuing => false;

    protected string NormalizeTopicName(string topicName) => BrokerName.Normalize(TopicPrefix + "-" + topicName);

    public async Task SendMessageAsync(string topic, string msg)
    {
        var config = new ProducerConfig()
        {
            BootstrapServers = KAFKA_BOOTSTRAP_SERVERS,
            BrokerAddressFamily = BrokerAddressFamily.V4,
        };
        using var producer = new ProducerBuilder<string, string>(config).Build();
        await producer.ProduceAsync(NormalizeTopicName(topic), new Message<string, string> { Key = msg[..1], Value = msg });
        Log($"Sent {msg}");
    }

    protected abstract string SetupConsumer(IConsumer<string, string> consumer, string topic);

    private async Task<string?> WaitForFirstMessageForGroupAsync(string groupId, string topic, int timeoutMs)
    {
        var receivedMessage = new TaskCompletionSource<string>();
        var msgHandler = await StartHandlingMessagesForGroupAsync(groupId, topic, receivedMessage.SetResult);
        _ = Task.Delay(timeoutMs).ContinueWith(_ => receivedMessage.SetCanceled());
        try
        {
            return await receivedMessage.Task;
        }
        catch (TaskCanceledException)
        {
            return null;
        }
        finally
        {
            await msgHandler.Stop();
        }
    }

    public async Task<string?> WaitForFirstMessageAsync(string topic, int timeoutMs)
    {
        return await WaitForFirstMessageForGroupAsync(DEFAULT_GROUP_ID, topic, timeoutMs);
    }

    private bool UsingDlQs = false;

    public async Task CreateAsync(string topic, int partitionCount, bool withDlq)
    {
        var config = new AdminClientConfig()
        {
            BootstrapServers = KAFKA_BOOTSTRAP_SERVERS,
            BrokerAddressFamily = BrokerAddressFamily.V4,
        };
        using var admin = new AdminClientBuilder(config).Build();

        var topicSpecification = new TopicSpecification
        {
            Name = NormalizeTopicName(topic),
            NumPartitions = partitionCount,
        };
        await admin.CreateTopicsAsync([topicSpecification]);
        _partitionCount = partitionCount;

        if (withDlq)
        {
            UsingDlQs = true;
            await CreateAsync(DlqName(topic), partitionCount, false);
        }

        Log($"Created topic {topic} with partitions {partitionCount}");
    }

    private class KafkaHandler(TaskCompletionSource pollingStopped, CancellationTokenSource cancellationTokenSource) : IMessageHandler
    {
        private readonly TaskCompletionSource pollingStopped = pollingStopped;
        private readonly CancellationTokenSource cancellationTokenSource = cancellationTokenSource;

        public async Task Stop()
        {
            cancellationTokenSource.Cancel();
            await pollingStopped.Task;
        }
    }

    private async Task DoMessageHandlerLoop(string groupId, string topic, Action<string> handler, TaskCompletionSource pollingStopped, CancellationToken cancellationToken)
    {

        var config = new ConsumerConfig
        {
            BootstrapServers = KAFKA_BOOTSTRAP_SERVERS,
            GroupId = groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            BrokerAddressFamily = BrokerAddressFamily.V4,
            EnableAutoOffsetStore = false,
        };

        using var consumer = new ConsumerBuilder<string, string>(config).Build();

        var failedOffsetCounts = new System.Collections.Concurrent.ConcurrentDictionary<long, int>();

        try
        {
            var id = SetupConsumer(consumer, topic);

            try
            {
                Log($"[{id}] Starting Consumer loop on {topic}...");
                while (true)
                {
                    var cr = consumer.Consume(cancellationToken);
                    var fullId = id + "-" + cr.Partition.Value;
                    try
                    {
                        var msg = cr.Message.Value;
                        Log($"[{fullId}] Received {msg} ({consumer.Position(new TopicPartition(NormalizeTopicName(topic), cr.Partition)).Value})");
                        handler(msg);
                        consumer.StoreOffset(cr);
                    }
                    catch (Exception ex)
                    {

                        if (UsingDlQs && failedOffsetCounts.TryGetValue(cr.Offset.Value, out int c) && c > 20)
                        {
                            Log($"[{fullId}] Failed processing msg {c} times, forwarding to dlq: {ex.Message}");
                            consumer.StoreOffset(cr);
                            await SendMessageAsync(DlqName(topic), cr.Message.Value);
                        }
                        else
                        {
                            Log($"[{fullId}] Failed processing msg: {ex.Message}");
                            if (UsingDlQs)
                            {
                                var newCount = failedOffsetCounts.AddOrUpdate(cr.Offset.Value, 1, (_, v) => v + 1);
                                Log($"[{fullId}] incrementing fail counter for {cr.Offset.Value} to {newCount}");
                            }
                            consumer.Seek(cr.TopicPartitionOffset);
                        }
                    }
                }
            }
            catch (OperationCanceledException)
            {
                pollingStopped.SetResult();
                Log($"[{id}] STOPPED");
            }
        }
        finally
        {
            consumer.Close();
        }
    }

    public async Task<IMessageHandler> StartHandlingMessagesAsync(string topic, Action<string> handler)
    {
        return await StartHandlingMessagesForGroupAsync(DEFAULT_GROUP_ID, topic, handler);
    }

    public async Task<IMessageHandler> StartHandlingMessagesForGroupAsync(string groupId, string topic, Action<string> handler)
    {
        var cts = new CancellationTokenSource();
        var pollingStopped = new TaskCompletionSource();
        var _ = Task.Run(() => DoMessageHandlerLoop(groupId, topic, handler, pollingStopped, cts.Token));
        await Task.Delay(ExpectedWarmupTime, TestContext.Current.CancellationToken);
        return new KafkaHandler(pollingStopped, cts);
    }

    public string DlqName(string to)
    {
        return $"{to}-dlq";
    }

    private class KafkaNode(BaseKafkaBroker broker, string name) : INode
    {
        private readonly List<string> subscriptions = [];
        public async Task Subscribe(string topic)
        {
            subscriptions.Add(topic);
            Log($"Subscribed Kafka node {name} to {topic}");
        }

        public async Task<IEnumerable<string?>> WaitForFirstMessagesAsync(int numMessages, int timeoutMs = 30000)
        {
            var waitingOnSubscriptions =
                subscriptions
                    .Select(s => broker.WaitForFirstMessageForGroupAsync(name, s, timeoutMs));
            var firstNumMessages = Task.WhenEach(waitingOnSubscriptions).Take(numMessages).ToBlockingEnumerable();
            return await Task.WhenAll(firstNumMessages);
        }
    }

    public INode CreateNodeAsync(string name)
    {
        return new KafkaNode(this, name);
    }

    public Task PublishMessageAsync(string topic, string msg) => SendMessageAsync(topic, msg);
}