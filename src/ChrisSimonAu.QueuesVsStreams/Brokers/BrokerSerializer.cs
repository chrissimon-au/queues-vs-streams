using Xunit.Sdk;
using ChrisSimonAu.QueuesVsStreams.Brokers;

[assembly: RegisterXunitSerializer(
    typeof(BrokerSerializer),
    typeof(IBroker), typeof(LowLevelKafkaBroker), typeof(RabbitMqBroker)
)]

namespace ChrisSimonAu.QueuesVsStreams.Brokers;

public class BrokerSerializer : IXunitSerializer
{
    public bool IsSerializable(Type type, object? value, out string failureReason)
    {
        if (type.IsAssignableTo(typeof(IBroker)))
        {
            failureReason = "";
            return true;
        }
        else
        {
            failureReason = "Not an instance of IBroker";
            return false;
        }
    }

    public string Serialize(object value) => value?.ToString() ?? "";

    public object Deserialize(Type type, string serializedValue)
    {
        return
            serializedValue switch
            {
                LowLevelKafkaBroker.Name => new LowLevelKafkaBroker(),
                HighLevelKafkaBroker.Name => new HighLevelKafkaBroker(),
                RabbitMqBroker.Name => new RabbitMqBroker(),
                _ => throw new Exception("Unknown")
            };
    }
}