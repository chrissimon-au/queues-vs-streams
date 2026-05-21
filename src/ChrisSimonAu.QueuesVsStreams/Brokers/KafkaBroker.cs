namespace ChrisSimonAu.QueuesVsStreams.Brokers;

using Confluent.Kafka;

public class KafkaBroker : IBroker
{
    private static readonly string KAFKA_BOOTSTRAP_SERVERS = $"localhost:{Environment.GetEnvironmentVariable("KAFKA_PORT")}";

    public async Task SendMessage(string topic, string msg)
    {
        var config = new ProducerConfig()
        {
            BootstrapServers = KAFKA_BOOTSTRAP_SERVERS,
        };
        using var producer = new ProducerBuilder<Null, string>(config).Build();
        await producer.ProduceAsync(topic, new Message<Null, string> { Value = msg });
    }

    public async Task<string> WaitForMessage(string topic)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = KAFKA_BOOTSTRAP_SERVERS,

            GroupId = "kafka-dotnet-getting-started",
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        var cts = new CancellationTokenSource();

        cts.CancelAfter(15000);

        using var consumer = new ConsumerBuilder<string, string>(config).Build(); ;
        consumer.Subscribe(topic);

        var cr = consumer.Consume(cts.Token);

        return cr.Message.Value;
    }

    public const string Name = "Kafka";

    public override string ToString() => Name;
}