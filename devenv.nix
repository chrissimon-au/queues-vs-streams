{ pkgs, lib, config, inputs, ... }:

{
  # https://devenv.sh/packages/
  packages = [
    pkgs.git
    pkgs.kcat
    pkgs.rabbitmqadmin-ng
  ];

  # https://devenv.sh/languages/
  languages.dotnet.enable = true;
  languages.dotnet.package = pkgs.dotnet-sdk_10;

  # https://devenv.sh/services/
  services.kafka.enable = true;
  services.rabbitmq = {
    enable = true;
    managementPlugin.enable = true;
  };
  services.nats = {
    enable = true;
    jetstream.enable = true;
  };
  services.redis.enable = true;

  scripts.data-reset.exec = ''
    echo "Deleting RabbitMq Queues..."
    rabbitmqadmin queues list --non-interactive | awk '{ print $1 } ' | xargs -L1 rabbitmqadmin delete queue --name
    echo "RabbitMq Queues Deleted."

    echo "Deleting RabbitMq Exchanges..."
    rabbitmqadmin exchanges list --non-interactive | awk '{ print $1 }' | grep -v "^amq" | grep -v "^/" | xargs -L1 rabbitmqadmin delete exchange --name 
    echo "RabbitMq Exchanges Deleted."

    echo "Deleting Kafka Topics..."
    kafka-topics.sh --bootstrap-server localhost:$KAFKA_PORT --list | grep -v "^__" | xargs -L1 kafka-topics.sh --bootstrap-server localhost:$KAFKA_PORT --delete --topic
    echo "Kafka Topics Deleted"
  '';

  processes = {
    code = {
      exec = ''
        code . -w
        devenv processes down
      '';
      after = [ 
        "devenv:processes:kafka"
        "devenv:processes:rabbitmq"
      ];
      restart.on = "never";
    };
  };
}
