namespace ChrisSimonAu.QueuesVsStreams.Brokers;

using RabbitMQ.AMQP.Client;
using RabbitMQ.AMQP.Client.Impl;
using System;
using System.Text;

public class RabbitMqBroker : IBroker
{
    private static readonly string RABBITMQ_HOST = Environment.GetEnvironmentVariable("RABBITMQ_HOST") ?? "";
    private static readonly string RABBITMQ_PORT = Environment.GetEnvironmentVariable("RABBITMQ_PORT") ?? "";
    private static readonly string BROKER_URI = $"amqp://guest:guest@{RABBITMQ_HOST}:{RABBITMQ_PORT}/%2f";

    public RabbitMqBroker()
    {

    }

    private async static Task<IConnection> Connect()
    {
        ConnectionSettings settings = ConnectionSettingsBuilder.Create()
            .Uri(new Uri(BROKER_URI))
            .ContainerId("tutorial-send")
            .Build();
        var environment = AmqpEnvironment.Create(settings);
        return await environment.CreateConnectionAsync();
    }

    private async static Task EnsureQueueExists(IConnection connection, string queueName)
    {

        IManagement management = connection.Management();
        IQueueSpecification queueSpec = management.Queue(queueName).Type(QueueType.QUORUM);
        await queueSpec.DeclareAsync();
    }

    public async Task SendMessage(string queueName, string body)
    {
        var connection = await Connect();
        await EnsureQueueExists(connection, queueName);

        IPublisher publisher = await connection.PublisherBuilder().Queue(queueName).BuildAsync();
        try
        {
            var message = new AmqpMessage(Encoding.UTF8.GetBytes(body));
            PublishResult pr = await publisher.PublishAsync(message);

            if (pr.Outcome.State != OutcomeState.Accepted)
            {
                throw new Exception($"Unexpected publish outcome: {pr.Outcome.State}");
            }

            Console.WriteLine($" [x] Sent {body}");
        }
        finally
        {
            await publisher.CloseAsync();
        }
    }

    public async Task<string> WaitForMessage(string queueName)
    {
        var connection = await Connect();
        await EnsureQueueExists(connection, queueName);

        var received = new TaskCompletionSource<string>();
        IConsumer consumer = await connection.ConsumerBuilder()
                   .Queue(queueName)
                   .MessageHandler((ctx, message) =>
                   {
                       var msg = Encoding.UTF8.GetString(message.Body()!);
                       ctx.Accept();
                       received.TrySetResult(msg);
                       return Task.CompletedTask;
                   })
                   .BuildAndStartAsync();

        return await received.Task;
    }

    public const string Name = "RabbitMq";

    public override string ToString() => Name;
}