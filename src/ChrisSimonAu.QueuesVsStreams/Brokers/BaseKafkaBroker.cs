namespace ChrisSimonAu.QueuesVsStreams.Brokers;

using Confluent.Kafka;
using Confluent.Kafka.Admin;

public abstract class BaseKafkaBroker : IBroker
{
    private static readonly string KAFKA_BOOTSTRAP_SERVERS = $"localhost:{Environment.GetEnvironmentVariable("KAFKA_PORT")}";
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

    public async Task<string?> WaitForFirstMessageAsync(string topic, int timeoutMs)
    {
        var receivedMessage = new TaskCompletionSource<string>();
        var msgHandler = await StartHandlingMessagesAsync(topic, receivedMessage.SetResult);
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

    public async Task CreateAsync(string topic, int partitionCount)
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

    private void DoMessageHandlerLoop(string topic, Action<string> handler, TaskCompletionSource pollingStopped, CancellationToken cancellationToken)
    {

        var config = new ConsumerConfig
        {
            BootstrapServers = KAFKA_BOOTSTRAP_SERVERS,
            GroupId = "queues-vs-streams-default",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            BrokerAddressFamily = BrokerAddressFamily.V4,
            EnableAutoOffsetStore = false,
        };

        using var consumer = new ConsumerBuilder<string, string>(config).Build();

        try
        {
            var id = SetupConsumer(consumer, topic);

            try
            {
                Log($"[{id}] Starting Consumer loop...");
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
                        Log($"[{fullId}] ({consumer.Position(new TopicPartition(NormalizeTopicName(topic), cr.Partition)).Value})");

                    }
                    catch (Exception ex)
                    {
                        Log($"[{fullId}] Failed processing msg: {ex.Message}");
                        Log($"[{fullId}] ({consumer.Position(new TopicPartition(NormalizeTopicName(topic), cr.Partition)).Value})");
                        consumer.Seek(cr.TopicPartitionOffset);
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
        var cts = new CancellationTokenSource();
        var pollingStopped = new TaskCompletionSource();
        var _ = Task.Run(() => DoMessageHandlerLoop(topic, handler, pollingStopped, cts.Token));
        await Task.Delay(ExpectedWarmupTime, TestContext.Current.CancellationToken);
        return new KafkaHandler(pollingStopped, cts);
    }
}