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

    private async Task<string> EnsureQueueExists(IConnection connection, string queueName, bool createDlq = false)
    {
        IManagement management = connection.Management();
        var normalizedName = BrokerName.Normalize(queueName);

        try
        {
            var q = await management.GetQueueInfoAsync(normalizedName);
            return q.Name();
        }
        catch
        {
            IQueueSpecification queueSpec = management.Queue(normalizedName).Type(QueueType.QUORUM);

            if (createDlq)
            {
                var dlqFullName = await EnsureQueueExists(connection, DlqName(queueName), false);
                await management.Exchange(dlqFullName).DeclareAsync();
                await management.Binding().SourceExchange(dlqFullName).DestinationQueue(dlqFullName).Key(dlqFullName).BindAsync();
                queueSpec = queueSpec.DeadLetterExchange(dlqFullName).DeadLetterRoutingKey(dlqFullName);
            }
            await queueSpec.DeclareAsync();
            return queueSpec.QueueName;
        }
    }

    private static async Task<string> EnsureExchangeExists(IConnection connection, string topicName, bool createDlq = false)
    {
        IManagement management = connection.Management();
        var normalizedName = BrokerName.Normalize(topicName);

        var exchangeSpec = management.Exchange(normalizedName);
        await exchangeSpec.DeclareAsync();

        return exchangeSpec.ExchangeName;

    }

    public async Task SendMessageAsync(string destination, string msg)
    {
        using var connection = await Connect();
        var queueName = await EnsureQueueExists(connection, destination);

        using var publisher = await connection.PublisherBuilder().Queue(queueName).BuildAsync();
        try
        {
            var message = new AmqpMessage(Encoding.UTF8.GetBytes(msg));
            PublishResult pr = await publisher.PublishAsync(message);

            if (pr.Outcome.State != OutcomeState.Accepted)
            {
                throw new Exception($"Unexpected publish outcome: {pr.Outcome.State}");
            }

            Log($"Sent {msg}");
        }
        finally
        {
            await publisher.CloseAsync();
        }
    }

    public async Task PublishMessageAsync(string topic, string msg)
    {
        using var connection = await Connect();
        var topicName = await EnsureExchangeExists(connection, topic);

        using var publisher = await connection.PublisherBuilder().Exchange(topicName).BuildAsync();
        try
        {
            var message = new AmqpMessage(Encoding.UTF8.GetBytes(msg));
            PublishResult pr = await publisher.PublishAsync(message);

            if (pr.Outcome.State != OutcomeState.Accepted)
            {
                throw new Exception($"Unexpected publish outcome: {pr.Outcome.State}");
            }

            Log($"Published {msg}");
        }
        finally
        {
            await publisher.CloseAsync();
        }
    }

    public async Task<string?> WaitForFirstMessageAsync(string to, int timeoutMs)
    {
        var receivedMessage = new TaskCompletionSource<string>();
        var msgHandler = await StartHandlingMessagesAsync(to, receivedMessage.SetResult);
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
            _ = Task.Delay(50).ContinueWith(_ => msgHandler.Stop());
        }
    }

    public const string Name = "RabbitMq";

    public bool SupportsDynamicConsumers => true;

    public bool SupportsRequeuing => true;

    public override string ToString() => Name;

    public async Task CreateAsync(string queueName, int _, bool withDlq)
    {
        using var connection = await Connect();
        await EnsureQueueExists(connection, queueName, withDlq);
        Log($"Created queue {queueName}");
    }

    private class RabbitMqHandler(string handlerId, IConsumer consumer) : IMessageHandler
    {
        private readonly string _handlerId = handlerId;
        private readonly IConsumer _consumer = consumer;

        public async Task Stop()
        {
            Log($"[{_handlerId}] STOPPING");
            await _consumer.CloseAsync();
            _consumer.Dispose();
        }
    }

    public async Task<IMessageHandler> StartHandlingMessagesAsync(string to, Action<string> handler)
    {
        var handlerId = Random.Shared.NextInt64(100).ToString();
        using var connection = await Connect();
        var queueName = await EnsureQueueExists(connection, to);

        var consumer = await connection.ConsumerBuilder()
            .Queue(queueName)
            .MessageHandler(async (ctx, message) =>
            {
                try
                {
                    var msg = Encoding.UTF8.GetString(message.Body()!);
                    Log($"[{handlerId}] Received {msg}");
                    handler(msg);
                    ctx.Accept();
                }
                catch (Exception ex)
                {
                    Log($"[{handlerId}] Failed processing msg: {ex.Message}");
                    await Task.Delay(100);
                    ctx.Requeue();
                }
            })
            .BuildAndStartAsync();
        Log($"[{handlerId}] Started handling messages on {to}");

        return new RabbitMqHandler(handlerId, consumer);
    }

    private const string DLQ_RAW_NAME = "dlq";

    public string DlqName(string to) => $"{to}-{DLQ_RAW_NAME}";

    private class RabbitMqNode(RabbitMqBroker broker, string name) : INode
    {
        public async Task Subscribe(string topic)
        {
            var connection = await Connect();
            var queueName = await broker.EnsureQueueExists(connection, name);
            var topicName = await EnsureExchangeExists(connection, topic);
            IManagement management = connection.Management();
            await management.Binding().SourceExchange(topicName).DestinationQueue(queueName).BindAsync();
            Log($"Subscribed node {name} to {topic}");
        }

        public async Task<IEnumerable<string?>> WaitForFirstMessagesAsync(int numMessages, int timeoutMs)
        {

            var receivedMessages = new List<string>();
            var finished = new TaskCompletionSource();
            _ = Task.Delay(timeoutMs).ContinueWith(_ => finished.SetCanceled());
            var handler = await broker.StartHandlingMessagesAsync(name, msg =>
            {
                receivedMessages.Add(msg);
                if (receivedMessages.Count == numMessages)
                {
                    finished.SetResult();
                }
            });

            try
            {
                await finished.Task;
                return receivedMessages;
            }
            finally
            {
                await handler.Stop();
            }
        }
    }

    public INode CreateNodeAsync(string name)
    {
        return new RabbitMqNode(this, name);
    }
}