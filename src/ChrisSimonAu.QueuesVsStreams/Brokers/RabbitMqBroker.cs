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

    private async static Task<string> EnsureQueueExists(IConnection connection, string queueName)
    {
        IManagement management = connection.Management();
        IQueueSpecification queueSpec = management.Queue(BrokerName.Normalize(queueName)).Type(QueueType.QUORUM);
        await queueSpec.DeclareAsync();
        Log($"Created queue {queueName}");
        return queueSpec.QueueName;
    }

    public async Task SendMessageAsync(string to, string body)
    {
        using var connection = await Connect();
        var queueName = await EnsureQueueExists(connection, to);

        using var publisher = await connection.PublisherBuilder().Queue(queueName).BuildAsync();
        try
        {
            var message = new AmqpMessage(Encoding.UTF8.GetBytes(body));
            PublishResult pr = await publisher.PublishAsync(message);

            if (pr.Outcome.State != OutcomeState.Accepted)
            {
                throw new Exception($"Unexpected publish outcome: {pr.Outcome.State}");
            }

            Log($"Sent {body}");
        }
        finally
        {
            await publisher.CloseAsync();
        }
    }

    public async Task<string?> WaitForMessageAsync(string to, int timeoutMs)
    {
        using var connection = await Connect();
        var queueName = await EnsureQueueExists(connection, to);

        var received = new TaskCompletionSource<string>();

        _ = Task.Delay(timeoutMs).ContinueWith(_ => received.TrySetCanceled());

        using var consumer = await connection.ConsumerBuilder()
                .Queue(queueName)
                .MessageHandler((ctx, message) =>
                {
                    var msg = Encoding.UTF8.GetString(message.Body()!);
                    ctx.Accept();
                    Log($"Received {msg}");
                    received.TrySetResult(msg);
                    return Task.CompletedTask;
                })
                .BuildAndStartAsync();

        try
        {
            return await received.Task;
        }
        catch (TaskCanceledException)
        {
            return null;
        }
        finally
        {
            await consumer.CloseAsync();
        }
    }

    public const string Name = "RabbitMq";

    public bool SupportsCompetingConsumer => true;

    public override string ToString() => Name;

    public async Task CreateAsync(string queueName, int partitionCount)
    {
        using var connection = await Connect();
        await EnsureQueueExists(connection, queueName);
    }

    private class RabbitMqHandler(int handlerId, IConsumer consumer) : IMessageHandler
    {
        private readonly int handlerId = handlerId;
        private readonly IConsumer consumer = consumer;

        public async Task Stop()
        {
            Log($"[{handlerId}] STOPPING");
            await consumer.CloseAsync();
            consumer.Dispose();
        }
    }

    private int nextHandlerId = 0;

    public async Task<IMessageHandler> StartHandlingMessagesAsync(string to, Action<string> handler)
    {
        var handlerId = nextHandlerId;
        nextHandlerId++;
        using var connection = await Connect();
        var queueName = await EnsureQueueExists(connection, to);

        var consumer = await connection.ConsumerBuilder()
            .Queue(queueName)
            .MessageHandler((ctx, message) =>
            {
                var msg = Encoding.UTF8.GetString(message.Body()!);
                ctx.Accept();
                Log($"[{handlerId}] Received {msg}");
                handler(msg);
                return Task.CompletedTask;
            })
            .BuildAndStartAsync();

        return new RabbitMqHandler(handlerId, consumer);
    }
}