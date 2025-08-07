package com.solace.connector.kafka.connect.sink.recordprocessor;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.solace.connector.kafka.connect.sink.SolRecordProcessorIF;
import com.solacesystems.jcsmp.BytesXMLMessage;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.SDTException;
import com.solacesystems.jcsmp.SDTMap;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SolAvroRecordProcessor implements SolRecordProcessorIF {
    private static final Logger logger = LoggerFactory.getLogger(SolAvroRecordProcessor.class);
    ObjectMapper mapper = new ObjectMapper();
    /**
     * Converts an Avro record consumed from Kafka into a Solace {@link BytesXMLMessage}.
     *
     * @param key   the Kafka record-key.
     * @param record the Kafka record-value, deserialized from Avro.
     * @return a new {@link BytesXMLMessage}.
     */
    @Override
    public BytesXMLMessage processRecord(String key, SinkRecord record) {
        BytesXMLMessage msg = JCSMPFactory.onlyInstance().createMessage(BytesXMLMessage.class);

        // Add Record Topic,Partition,Offset to Solace Msg
        String kafkaTopic = record.topic();
        SDTMap userHeader = JCSMPFactory.onlyInstance().createMap();
        try {
            userHeader.putString("k_topic", kafkaTopic);
            userHeader.putInteger("k_partition", record.kafkaPartition());
            userHeader.putLong("k_offset", record.kafkaOffset());
        } catch (SDTException e) {
            logger.error("Received Solace SDTException {}, with the following: {} ",
                    e.getCause(), e.getStackTrace());
        }
        msg.setProperties(userHeader);
        msg.setApplicationMessageType("ResendOfKafkaTopic: " + kafkaTopic);

        try {
            JsonNode node = convertValue(record.value());
            byte[] attachment = mapper.writeValueAsBytes(node);
            msg.writeAttachment(attachment);
        } catch (JsonProcessingException e) {
            logger.error("Could not serialize message in topic={}, partition={}, offset={}: {}", kafkaTopic, record.kafkaPartition(), record.kafkaOffset(), e);
            return null;
        }

        return msg;
    }

    private JsonNode convertValue(Object value) {
        if (value instanceof Struct) {
            Struct struct = (Struct) value;
            ObjectNode node = mapper.createObjectNode();
            for (Field field : struct.schema().fields()) {
                node.set(field.name(), convertValue(struct.get(field)));
            }
            return node;
        }
        return mapper.valueToTree(value);
    }
}
