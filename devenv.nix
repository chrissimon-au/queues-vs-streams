{ pkgs, lib, config, inputs, ... }:

{
  # https://devenv.sh/packages/
  packages = [
    pkgs.git
  ];

  # https://devenv.sh/languages/
  languages.dotnet.enable = true;
  languages.dotnet.package = pkgs.dotnet-sdk_10;

  # https://devenv.sh/services/
  services.kafka.enable = true;
  services.rabbitmq.enable = true;
  services.rabbitmq.managementPlugin.enable = true;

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
