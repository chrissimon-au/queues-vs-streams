# It's like 10,000 streams what what you need is a queue

This repository supports a conference talk by [Chris Simon](https://chrissimon.au) called [It's like 10,000 streams when what you need is a queue](https://chrissimon.au/speaking/talks/10000-steams-when-what-you-need-is-a-queue/?read-more=1).

It consists of some integration tests in c# that demonstrate 

## Running locally

Integration test dependencies ([RabbitMq](https://www.rabbitmq.com/) & [Kafka](https://kafka.apache.org/)) are managed using [Devenv](https://devenv.sh/).

### Getting Started

1. [Install Devenv](https://devenv.sh/getting-started/#installation)
   1. Note: The first step is to install Nix. A recommended alternative to the Nix installation instructions from the Devenv Getting Started Guide is [Determinate Nix](https://docs.determinate.systems/determinate-nix/#getting-started)
2. Run `devenv up`
   1. This will setup all dependencies, including starting instances of messaging systems.
   2. It will also start VsCode once services are running.  Remove the `code` process block from `devenv.nix` if you don't want this, or replace the `code . -w` command with a blocking CLI invocation of your preferred editor.
3. Run tests:
   1. From a shell within the devenv process environment (e.g. a VsCode terminal window): 
      1. cd `src`  
      2. `dotnet test --logger "console;verbosity=detailed"` to run tests and review all logs
4. Inspect outcomes
   1. Review logs in the test run output
   2. Review RabbitMq queues and contents in the [RabbitMq Admin Console](http://localhost:15672/) (u/p: guest/guest)
   3. Review Kafka topics - VsCode extension [Kafka Client](https://marketplace.visualstudio.com/items?itemName=NipunaPerera.vscode-kafka-client) works well as a lightweight option.
5. Reset the state of the broker systems by running `data-reset` (a script defined in `devenv.nix`) which will delete all Kafka topics, RabbitMq queues and exchanges.