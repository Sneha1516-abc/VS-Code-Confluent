# Kafka Streams Simple

This project contains a Java 21 Kafka Streams application that consumes from a topic, prints them to the console, and produces the results to a Kafka topic.


## Getting Started

### Prerequisites

We assume that you already have Java 21 and Gradle installed.
The template was last tested against OpenJDK 21.0.2 and Gradle 8.7.  
You'll need to create two topics: `input` and `output` in order for this example to run.

If needed, you can install the prerequisites by [installing SDKMAN!](https://sdkman.io/install) and
running the following command in the root directory of this project:

```shell
sdk env install
```

### Installation

You can compile this project by running the following command in the root directory of this project:

```shell
gradle build
```

Finally, you can build a JAR:

```shell
gradle shadowJar
```

The generated JAR can be found in the folder `build/libs`.

### Usage

You can execute the Kafka Streams application by executing:

```shell
java -jar build/libs/kafka-streams-simple-0.0.1.jar
```

In order to verify the results of your input and output topics, you will need to produce a message to the input topic.

See the instructions for [producing a message](https://docs.confluent.io/cloud/current/client-apps/topics/messages.html#produce-new-messages-to-topics).

Then copy/paste this into the value field:

```json
{
  "id": "123e4567-e89b-12d3-a456-426614174000",
  "timestamp": 1638360000000,
  "customer": {
    "name": "John Smith",
    "email": "john.smith@example.com",
    "address": "123 Main St, Suite 456, Anytown, ST 12345",
    "phone": "(555) 123-4567"
  },
  "order": {
    "orderId": "AB123456",
    "product": "Ergonomic Steel Keyboard",
    "price": "199.99",
    "department": "Electronics",
    "quantity": 2
  }
}
```

Enter this for the key:

```json
{
  "id": "123e4567-e89b-12d3-a456-426614174000"
}
```

Click "Produce". You can verify the augmented data message in your output topic in the Confluent Cloud interface.

### Using Docker

This project includes a Docker Compose configuration that you can use to run the Kafka Streams
application. Execute the following command in the root directory to build the container image and
run it:

```shell
docker compose up --build
```

### Using Schema Registry

If you are using Schema Registry, you will find Avro schemas in the directory `src/main/resources/avro`: [event.avsc](./src/main/resources/avro/event.avsc), [order.avsc](./src/main/resources/avro/order.avsc), and [customer.avsc](./src/main/resources/avro/customer.avsc). If you are not using Schema Registry, you can ignore these files and use them only if you want to introduce Schema Registry.
