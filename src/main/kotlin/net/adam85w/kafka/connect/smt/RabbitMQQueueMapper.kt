package net.adam85w.kafka.connect.smt

import org.apache.kafka.common.config.AbstractConfig
import org.apache.kafka.common.config.ConfigDef
import org.apache.kafka.connect.connector.ConnectRecord
import org.apache.kafka.connect.data.Schema
import org.apache.kafka.connect.data.SchemaBuilder
import org.apache.kafka.connect.data.Struct
import org.apache.kafka.connect.transforms.Transformation
import org.slf4j.LoggerFactory

/**
 * Maps the source RabbitMQ queue name onto a specific field in the event payload.
 * <p>
 * This Single Message Transform (SMT) is highly useful in scenarios where messages
 * originating from multiple distinct queues are consolidated into a single Kafka topic.
 * By injecting a discriminator field, downstream consumers can easily identify the
 * original source queue of the event.
 * <p>
 * Key configurations:
 * <ul>
 *   <li>{@code queue.mapping.field} - The target discriminator field name in the output schema.</li>
 *   <li>{@code queue.mapping.map} - The dictionary mapping source queues to discriminator values.</li>
 *   <li>{@code queue.mapping.default} - The fallback value if a specific queue mapping is missing.</li>
 * </ul>
 */
open class RabbitMQQueueMapper<R : ConnectRecord<R>> : Transformation<R>  {

    private val logger = LoggerFactory.getLogger(RabbitMQQueueMapper::class.java)

    /**
     * Queue mapper configuration reference.
     */
    companion object {
        const val QUEUE_MAPPING_FIELD = "queue.mapping.field"
        const val QUEUE_MAPPING_MAP = "queue.mapping.map"
        const val QUEUE_MAPPING_DEFAULT = "queue.mapping.default"
        val CONFIG_DEV: ConfigDef = ConfigDef().define(
            QUEUE_MAPPING_FIELD,
            ConfigDef.Type.STRING,
            ConfigDef.Importance.HIGH,
            "Field name (discriminator)"
        ).define(
            QUEUE_MAPPING_MAP,
            ConfigDef.Type.LIST,
            ConfigDef.Importance.HIGH,
            "Map of queue_name:value (q1:val1,q2:val2)"
        ).define(
            QUEUE_MAPPING_DEFAULT,
            ConfigDef.Type.STRING,
            ConfigDef.Importance.HIGH,
            "The default value for an undefined queue"
        )
    }

    /**
     * Configuration properties specific to the mapper.
     */
    private var params: Params? = null

    override fun apply(record: R?): R? {
        if (params == null) {
            throw IllegalStateException("RabbitMQQueueMapper parameters are mandatory")
        }
        val queue = record?.headers()?.lastWithName("rabbitmq.routing.key")?.value().toString()
        logger.debug("Start mapping event for queue: $queue")
        val mappedValue = params!!.queueToValueMap.getOrDefault(queue, params!!.defaultValue)
        if (record?.value() is Struct) {
            val oldSchema = record.valueSchema()
            val schemaBuilder = SchemaBuilder.struct().name(oldSchema.name())
            logger.debug("Mapping all fields from old schema")
            for (field in oldSchema.fields()) {
                schemaBuilder.field(field.name(), field.schema())
            }
            logger.debug("Adding discriminator field to schema")
            schemaBuilder.field(params!!.field, Schema.OPTIONAL_STRING_SCHEMA)
            val newSchema = schemaBuilder.build()
            logger.debug("Creating new payload")
            val newStruct = Struct(newSchema)
            for (field in newSchema.fields()) {
                if (field.name().equals(params!!.field)) {
                    newStruct.put(field, mappedValue)
                    continue
                }
                newStruct.put(field, (record.value() as Struct).get(field))
            }
            logger.debug("Completed mapping for queue: $queue")
            return record.newRecord(
                record.topic(), record.kafkaPartition(),
                record.keySchema(), record.key(),
                newSchema, newStruct, record.timestamp(),
                record.headers()
            )
        }
        logger.debug("Event payload is not a struct for queue: $queue")
        return record
    }

    override fun config(): ConfigDef? {
        return CONFIG_DEV
    }

    override fun close() {
    }

    override fun configure(configs: MutableMap<String?, *>) {
        logger.info("Initializing RabbitMQ Queue Mapper configuration")
        val config = AbstractConfig(CONFIG_DEV, configs)
        params = Params(obtainConfigField(config),
            obtainConfigMap(config),
            obtainDefaultValue(config))
    }

    private fun obtainConfigField(config: AbstractConfig): String {
        val field = config.getString(QUEUE_MAPPING_FIELD)
        logger.info("Mapping field: $field")
        if (field == null || field.isBlank()) {
            throw IllegalArgumentException("The $QUEUE_MAPPING_FIELD field is mandatory")
        }
        return field
    }

    private fun obtainConfigMap(config: AbstractConfig): MutableMap<String, String> {
        val result: MutableMap<String, String> = LinkedHashMap()
        val map = config.getList(QUEUE_MAPPING_MAP)
        logger.info("Mapping map: $map")
        for (expression in map) {
            val pair = expression.split(":")
            if (pair.size == 2) {
                result[pair[0].trim()] = pair[1].trim()
                continue
            }
            throw IllegalArgumentException("Invalid configuration map format for $QUEUE_MAPPING_MAP." +
                    "Expected format is 'queue_name:value', but found: $pair")
        }
        return result
    }

    private fun obtainDefaultValue(config: AbstractConfig): String {
        val default = config.getString(QUEUE_MAPPING_DEFAULT)
        logger.info("Mapping default value: $default")
        if (default == null || default.isBlank()) {
            throw IllegalArgumentException("The $QUEUE_MAPPING_DEFAULT field is mandatory")
        }
        return default
    }

    private class Params(val field: String,
                         val queueToValueMap: MutableMap<String, String>,
                         val defaultValue: String)
}