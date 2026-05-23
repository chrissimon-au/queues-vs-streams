namespace ChrisSimonAu.QueuesVsStreams.Brokers;

using Confluent.Kafka;

public class HighLevelKafkaBroker : BaseKafkaBroker
{
    protected override string SetupConsumer(IConsumer<string, string> consumer, string topic)
    {
        consumer.Subscribe(NormalizeTopicName(topic));
        return Random.Shared.NextInt64(100).ToString();
    }

    public override bool SupportsDynamicConsumers => true;

    protected override string TopicPrefix => "hl";

    public override int ExpectedWarmupTime => 10000;

    public const string Name = "HighLevelKafka";

    public override string ToString() => Name;
}