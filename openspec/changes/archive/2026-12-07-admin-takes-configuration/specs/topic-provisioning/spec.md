## MODIFIED Requirements

### Requirement: Topic declaration
The Admin package SHALL let a program declare each topic with `AddCommand<TCommand>(topic, partitions, park)` or `AddEvent<TEvent>(topic, partitions, park)` of `AdminConfigurator`, with a Kafka `Command` or `Event` type. `partitions` is `-1` (the broker's default) or `1` to `100000`; `park` adds the `.error` and `.fault` topics. A declaration with an invalid name, a partition count out of range, or a name declared twice, park topics included, SHALL fail the run before it connects.

#### Scenario: A declared topic is provisioned with its partitions
- GIVEN a program that declares `AddCommand<PlaceOrder>("shop.v1.orders.place.command", 4, park: false)`, WHEN it calls `AdminContext.ProvisionTopics`, THEN the topic `shop.v1.orders.place.command` is provisioned with 4 partitions

#### Scenario: A topic declared twice
- GIVEN a program that declares `shop.v1.orders.place.command` twice, WHEN it calls `AdminContext.ProvisionTopics`, THEN it returns `1`, the output names `shop.v1.orders.place.command` as declared twice, and no request reaches the broker

#### Scenario: A partition count out of range
- GIVEN a program that declares `shop.v1.orders.cancel.command` with `-2` partitions, WHEN it calls `AdminContext.ProvisionTopics`, THEN it returns `1`, the output is `failed: 'shop.v1.orders.cancel.command' declares -2 partitions; use -1 or 1 to 100000.`, and no request reaches the broker

#### Scenario: A blank name
- GIVEN a program that declares a topic with a blank name, WHEN it calls `AdminContext.ProvisionTopics`, THEN it returns `1`, the output is `failed: A topic to create has a blank name.`, and no request reaches the broker

#### Scenario: A name with a character that Kafka does not allow
- GIVEN a program that declares `orders/placed`, WHEN it calls `AdminContext.ProvisionTopics`, THEN it returns `1`, the output is `failed: 'orders/placed' is not a valid topic name; use ASCII letters, digits, '.', '_' and '-'.`, and no request reaches the broker

#### Scenario: A name too long for its park topics
- GIVEN a program that declares a name of 244 characters with `park` `true`, WHEN it calls `AdminContext.ProvisionTopics`, THEN it returns `1` and no request reaches the broker; the same name with `park` `false` is accepted

## ADDED Requirements

### Requirement: Configuration from the program
`AdminContext.ProvisionTopics(configuration, admin)` SHALL read the `Bus:Admin` section only from the `IConfiguration` that the program passes, as `AddBusContext(configuration, ...)` reads `Bus:Producer` and `Bus:Consumer`. The package SHALL read no file, environment variable or command-line argument by itself.

#### Scenario: The program's configuration sets the connection
- GIVEN a configuration with `Bus:Admin:BootstrapServers`, `Bus:Admin:SaslUsername` and `Bus:Admin:SaslPassword` `"secret"`, WHEN the program calls `AdminContext.ProvisionTopics(configuration, admin)`, THEN it connects with the password `secret`

#### Scenario: A required value is missing
- GIVEN a configuration that does not set `Bus:Admin:SaslPassword`, WHEN the program calls `AdminContext.ProvisionTopics`, THEN it returns `1`, the output names `Bus:Admin:SaslPassword`, and no request reaches the broker

#### Scenario: An appsettings.json that the program did not pass
- GIVEN an `appsettings.json` with a complete `Bus:Admin` section in the program's folder, and an empty configuration passed to `AdminContext.ProvisionTopics`, WHEN the program calls it, THEN it returns `1`, the output names `Bus:Admin`, and no request reaches the broker

## REMOVED Requirements

### Requirement: Configuration sources
**Reason**: The package no longer builds its own configuration. The program builds it, with the sources that it chooses, and passes it, as a service passes its configuration to `AddBusContext`.

**Migration**: Replace `AdminContext.ProvisionTopics(args, topics => ...)` with `AdminContext.ProvisionTopics(builder.Configuration, admin => ...)`, where `builder` is `Host.CreateApplicationBuilder(new HostApplicationBuilderSettings() { Args = args, ContentRootPath = AppContext.BaseDirectory })`. A malformed `appsettings.json` now fails when the program builds its configuration, before it calls the package.
