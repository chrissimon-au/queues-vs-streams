namespace ChrisSimonAu.QueuesVsStreams;

using Confluent.Kafka;
using RabbitMQ.AMQP.Client;
using RabbitMQ.AMQP.Client.Impl;
using System.Text;

public class SimpleMessageSend
{

    public static readonly string KAFKA_BOOTSTRAP_SERVERS = $"localhost:{Environment.GetEnvironmentVariable("KAFKA_PORT")}";


    [Fact]
    public async Task SendWithKafka()
    {
        var config = new ProducerConfig
        {
            BootstrapServers = KAFKA_BOOTSTRAP_SERVERS,
        };

        var topicName = "test-topic";

        using var p = new ProducerBuilder<Null, string>(config).Build();

        try
        {
            var dr = await p.ProduceAsync(topicName, new Message<Null, string> { Value = "test" });
            Console.WriteLine($"Delivered '{dr.Value}' to '{dr.TopicPartitionOffset}'");
        }
        catch (ProduceException<Null, string> e)
        {
            Console.WriteLine($"Delivery failed: {e.Error.Reason}");
        }

        var consumerConfig = new ConsumerConfig
        {
            // User-specific properties that you must set
            BootstrapServers = KAFKA_BOOTSTRAP_SERVERS,

            // Fixed properties
            GroupId = "kafka-dotnet-getting-started",
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        var cts = new CancellationTokenSource();

        cts.CancelAfter(20000);

        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build(); ;
        consumer.Subscribe(topicName);

        var cr = consumer.Consume(cts.Token);
        Console.WriteLine($"Consumed event from topic {topicName}: key = {cr.Message.Key,-10} value = {cr.Message.Value}");

    }

    [Fact]
    public async Task SendWithRabbitMq()
    {
        const string brokerUri = "amqp://guest:guest@localhost:5672/%2f";

        ConnectionSettings settings = ConnectionSettingsBuilder.Create()
            .Uri(new Uri(brokerUri))
            .ContainerId("tutorial-send")
            .Build();

        IEnvironment environment = AmqpEnvironment.Create(settings);
        IConnection connection = await environment.CreateConnectionAsync();

        try
        {
            IManagement management = connection.Management();
            IQueueSpecification queueSpec = management.Queue("hello").Type(QueueType.QUORUM);
            await queueSpec.DeclareAsync();

            var received = new TaskCompletionSource<bool>();

            IPublisher publisher = await connection.PublisherBuilder().Queue("hello").BuildAsync();
            try
            {
                const string body = "Hello World!";
                var message = new AmqpMessage(Encoding.UTF8.GetBytes(body));
                PublishResult pr = await publisher.PublishAsync(message);
                if (pr.Outcome.State != OutcomeState.Accepted)
                {
                    Console.Error.WriteLine($"Unexpected publish outcome: {pr.Outcome.State}");
                    Environment.Exit(1);
                }

                Console.WriteLine($" [x] Sent {body}");

                IConsumer consumer = await connection.ConsumerBuilder()
                    .Queue("hello")
                    .MessageHandler((ctx, message) =>
                    {
                        Console.WriteLine($"Received a message: {Encoding.UTF8.GetString(message.Body()!)}");
                        ctx.Accept();
                        received.TrySetResult(true);
                        return Task.CompletedTask;
                    })
                    .BuildAndStartAsync();

                var msgReceived = await received.Task;

                Assert.True(msgReceived);
            }
            finally
            {
                await publisher.CloseAsync();
            }
        }
        finally
        {
            await connection.CloseAsync();
            await environment.CloseAsync();
        }
    }

}
