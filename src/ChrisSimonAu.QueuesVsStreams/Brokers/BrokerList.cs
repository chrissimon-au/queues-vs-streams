using System.Collections;
using System.Dynamic;

namespace ChrisSimonAu.QueuesVsStreams.Brokers;

public class BrokerList : TheoryData<IBroker>
{
    private void AddBroker<T>() where T : IBroker, new() => Add(new(new T()));

    public BrokerList()
    {
        AddBroker<LowLevelKafkaBroker>();
        AddBroker<HighLevelKafkaBroker>();
        AddBroker<RabbitMqBroker>();
    }
}