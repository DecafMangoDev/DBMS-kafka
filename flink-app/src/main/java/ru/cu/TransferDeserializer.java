package ru.cu;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import static java.nio.charset.StandardCharsets.UTF_8;

public class TransferDeserializer implements KafkaRecordDeserializationSchema<Transfer> {
    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Transfer> out) {
        out.collect(new Transfer(new String(record.key(), UTF_8), new String(record.value(), UTF_8)));
    }

    @Override
    public TypeInformation<Transfer> getProducedType() {
        return TypeInformation.of(Transfer.class);
    }
}
