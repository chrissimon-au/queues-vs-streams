using System.Collections;
using System.Dynamic;

namespace ChrisSimonAu.QueuesVsStreams;

public class Brokers : TheoryData<IBroker>
{
    private void AddBroker<T>() where T : IBroker, new() => Add(new(new T()));

    public Brokers()
    {
        AddBroker<KafkaBroker>();
        AddBroker<RabbitMqBroker>();
    }
}