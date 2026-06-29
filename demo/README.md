# Description

This demo assumes the existence of two separate RabbitMQ queues: one dedicated to free articles (`articles.free`) and another for premium articles (`articles.premium`).

The primary goal of this demonstration is to migrate and merge both types of articles into a single, consolidated Kafka topic named `articles`. The events within this new target topic are strictly typed using an Avro schema. To distinguish between the incoming event sources, the schema includes a discriminator field named `type`. Its value is dynamically assigned based on the source data: it is set to `"premium"` for premium articles and `"free"` for free articles.

The following diagram illustrates the architecture and data flow of this process:
![Migration Diagram](assets/migration_diagram.png)

# Running demo

To execute the demo, follow these steps:

1. **Start the Infrastructure:** Spin up the Confluent Platform and RabbitMQ environments using either `docker-compose` or `podman-compose`.
2. **Configure the Services:** Create the required queues in RabbitMQ. Next, deploy the connector to Kafka Connect using the configuration provided in the `articles_connector_config.json` file.
3. **Send Test Data:** Once the setup is complete and running, you can start publishing test articles to the RabbitMQ queues by executing the provided `send_free_article.sh` and `send_premium_article.sh` scripts.

## Tools Used

- **Confluent Platform**: https://docs.confluent.io/platform/current/overview.html
- **RabbitMQ**: https://www.rabbitmq.com/
- **RabbitMQ Connector**: https://www.confluent.io/hub/confluentinc/kafka-connect-rabbitmq
- **JSON Schema Connector**: https://www.confluent.io/hub/jcustenborder/kafka-connect-json-schema
- **podman / podman-compose**
- **curl**
- **Kotlin**

# Author
Adam Woźniak <adam85.w@gmail.com>