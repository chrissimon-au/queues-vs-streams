namespace ChrisSimonAu.QueuesVsStreams.Brokers;

using System.Runtime.CompilerServices;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Testing.Platform.Extensions.TestFramework;

public class KafkaBroker : IBroker
{
    private static readonly string KAFKA_BOOTSTRAP_SERVERS = $"localhost:{Environment.GetEnvironmentVariable("KAFKA_PORT")}";
    private int _partitionCount = 1;
    private readonly Lock _nextPartitionLock = new();
    private int _nextPartition = 0;

    public async Task SendMessageAsync(string topic, string msg)
    {
        var config = new ProducerConfig()
        {
            BootstrapServers = KAFKA_BOOTSTRAP_SERVERS,
            BrokerAddressFamily = BrokerAddressFamily.V4,
        };
        using var producer = new ProducerBuilder<string, string>(config).Build();
        await producer.ProduceAsync(BrokerName.Normalize(topic), new Message<string, string> { Key = msg[..1], Value = msg });
        Log($"Sent {msg}");
    }

    public Task<string?> WaitForMessageAsync(string topic, int timeoutMs)
    {
        return Task.Run(() => WaitForMessage(topic, timeoutMs));
    }

    private int AssignNextPartition(IConsumer<string, string> consumer, string topic)
    {
        TopicPartitionOffset topicPartitionOffset;
        using (_nextPartitionLock.EnterScope())
        {
            Log($"[{_nextPartition}] Assigning to partition {_nextPartition} of {_partitionCount}");
            var tp = new TopicPartition(BrokerName.Normalize(topic), new Partition(_nextPartition));
            topicPartitionOffset = new TopicPartitionOffset(
                tp,
                Offset.Stored
            );
            _nextPartition = (_nextPartition + 1) % _partitionCount;
        }

        consumer.Assign([topicPartitionOffset]);
        return topicPartitionOffset.Partition.Value;
    }

    private async Task<string?> WaitForMessage(string topic, int timeoutMs)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = KAFKA_BOOTSTRAP_SERVERS,
            GroupId = "queues-vs-streams-default",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            BrokerAddressFamily = BrokerAddressFamily.V4,
        };

        var cts = new CancellationTokenSource();

        cts.CancelAfter(timeoutMs);

        using var consumer = new ConsumerBuilder<string, string>(config).Build();

        try
        {
            var id = AssignNextPartition(consumer, topic);
            try
            {
                Log($"[{id}] Starting Consumer...");
                var cr = consumer.Consume(cts.Token);

                var msg = cr.Message.Value;
                Log($"[{id}] Received {msg}");
                return msg;
            }
            catch (OperationCanceledException)
            {
                Log($"[{id}] TIMED OUT");
                return null;
            }
        }
        finally
        {
            consumer.Close();
        }
    }

    public bool SupportsCompetingConsumer => false;

    public const string Name = "Kafka";

    public override string ToString() => Name;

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
            Name = BrokerName.Normalize(topic),
            NumPartitions = partitionCount,
        };
        await admin.CreateTopicsAsync([topicSpecification]);
        _partitionCount = partitionCount;
        Log($"Created topic {topic} with partitions {partitionCount}");
    }

    private class KafkaHandler(TaskCompletionSource pollingStopped, CancellationTokenSource cancellationTokenSource) : IMessageHandler
    {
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
        };

        using var consumer = new ConsumerBuilder<string, string>(config).Build();


        try
        {
            var id = AssignNextPartition(consumer, topic);

            try
            {
                Log($"[{id}] Starting Consumer loop...");
                while (true)
                {

                    var cr = consumer.Consume(cancellationToken);

                    var msg = cr.Message.Value;
                    Log($"[{id}] Received {msg}");
                    handler(msg);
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
        return new KafkaHandler(pollingStopped, cts);
    }
}