namespace ChrisSimonAu.QueuesVsStreams.Brokers;

using System.Diagnostics.CodeAnalysis;
using Confluent.Kafka;
using RabbitMQ.AMQP.Client;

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
        await producer.ProduceAsync(BrokerName.Normalize(topic), new Message<Null, string> { Value = msg });
    }

    public async Task<string?> WaitForMessage(string topic, int timeoutMs)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = KAFKA_BOOTSTRAP_SERVERS,
            GroupId = "queues-vs-streams-default",
            BrokerAddressFamily = BrokerAddressFamily.V4,
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        var cts = new CancellationTokenSource();

        cts.CancelAfter(timeoutMs);

        using var consumer = new ConsumerBuilder<string, string>(config).Build();

        try
        {
            consumer.Subscribe(BrokerName.Normalize(topic));

            ConsumeResult<string, string>? cr = null;

            while ((cr = consumer.Consume(TimeSpan.Zero)) == null && !cts.Token.IsCancellationRequested)
            {
                await Task.Delay(50);
            }

            return cr?.Message.Value;
        }
        catch (OperationCanceledException)
        {
            return null;
        }
        finally
        {
            consumer.Close();
        }
    }

    public const string Name = "Kafka";

    public override string ToString() => Name;
}