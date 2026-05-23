namespace ChrisSimonAu.QueuesVsStreams.Brokers;

using Confluent.Kafka;

public class LowLevelKafkaBroker : BaseKafkaBroker
{
    private readonly Lock _nextPartitionLock = new();
    private int _nextPartition = 0;

    protected override int SetupConsumer(IConsumer<string, string> consumer, string topic)
    {
        TopicPartitionOffset topicPartitionOffset;
        using (_nextPartitionLock.EnterScope())
        {
            Log($"[{_nextPartition}] Assigning to partition {_nextPartition} of {_partitionCount}");
            var tp = new TopicPartition(NormalizeTopicName(topic), new Partition(_nextPartition));
            topicPartitionOffset = new TopicPartitionOffset(
                tp,
                Offset.Stored
            );
            _nextPartition = (_nextPartition + 1) % _partitionCount;
        }

        consumer.Assign([topicPartitionOffset]);
        return topicPartitionOffset.Partition.Value;
    }

    public override bool SupportsDynamicConsumers => false;

    protected override string TopicPrefix => "ll";

    public override int ExpectedWarmupTime => 400;

    public const string Name = "LowLevelKafka";

    public override string ToString() => Name;
}