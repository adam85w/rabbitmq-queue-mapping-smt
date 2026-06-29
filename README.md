# Description
This project involves the design and implementation of a custom Single Message Transform (SMT) for Kafka Connect, specifically tailored to work alongside the RabbitMQ Source Connector. The primary objective is to consolidate message streams by enabling the ingestion of data from multiple RabbitMQ queues into a single, unified Kafka topic.

To ensure downstream consumers can distinguish the origin or type of each message, the SMT dynamically injects a configurable discriminator field into the message payload based on predefined mapping rules. The project is implemented entirely in Kotlin, ensuring modern, concise, and safe code while maintaining full interoperability with the Java-based Kafka Connect API.

# Configuration
The list of properties that are configurable for the SMT:

* `queue.mapping.field`
  * The value of this parameter defines the name of the target field within the output schema that is intended to act as the discriminator field.
* `queue.mapping.map`
  * This parameter describes how queues are mapped to specific discriminator field values. It expects a string in the format <queue_name1>:<discriminator_value1>,<queue_name2>:<discriminator_value2>. In this syntax, multiple mapping pairs are separated by a comma (,), while within each pair, the queue name and the corresponding discriminator value are separated by a colon (:).
* `queue.mapping.default`
  * This parameter defines the fallback discriminator value to be used for the field specified in `queue.mapping.field`. It applies this default value whenever the current queue does not have an explicit mapping defined within the `queue.mapping.map` property.

# Build & Deployment
To compile the Kotlin source code and package the SMT into a deployable artifact, navigate to the root directory of the project and execute the following Maven command:

```bash
mvn clean package
```

Once the build is complete, grab the generated JAR file (`rabbitmq-queue-mapping-smt.jar`) from the `target/` directory. To install the plugin, create a dedicated folder for it within your Kafka Connect `plugin.path` directory and place the JAR file inside.

# Author
Adam Woźniak <adam85.w@gmail.com>