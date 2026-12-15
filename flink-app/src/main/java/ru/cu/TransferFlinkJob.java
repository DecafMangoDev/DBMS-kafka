package ru.cu;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.function.SerializableFunction;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.time.Duration;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Сервис переводов между счетами на Apache Flink, заготовка домашней работы по неделям 13–14.
 * <p/>
 * Параметры задания:
 *   --bootstrap      адреса брокеров, по умолчанию kafka-1:9092,kafka-2:9092,kafka-3:9092
 *   --input-topic    входной топик, по умолчанию transfers
 *   --output-prefix  префикс выходных топиков: <префикс>.ledger, <префикс>.balances, <префикс>.duplicates
 *   --guarantee      at_least_once или exactly_once
 *
 * Сборка: mvn package, результат – target/transfers-flink.jar.
 * Запуск на кластере стенда:
 *   docker compose exec jobmanager flink run -d /flink-app/target/transfers-flink.jar --output-prefix eos --guarantee exactly_once
 */
public class TransferFlinkJob {

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        String bootstrap = params.get("bootstrap", "kafka-1:9092,kafka-2:9092,kafka-3:9092");
        String inputTopic = params.get("input-topic", "transfers");
        String outputPrefix = params.getRequired("output-prefix");
        String guarantee = params.get("guarantee", "exactly_once");
        System.out.printf("Запуск: bootstrap=%s, input=%s, prefix=%s, guarantee=%s%n",
                bootstrap, inputTopic, outputPrefix, guarantee);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        boolean exactlyOnce = switch (guarantee) {
            case "exactly_once" -> true;
            case "at_least_once" -> false;
            default -> throw new IllegalArgumentException("Неизвестная гарантия: " + guarantee);
        };
        env.enableCheckpointing(10_000, exactlyOnce
                ? CheckpointingMode.EXACTLY_ONCE : CheckpointingMode.AT_LEAST_ONCE);

        var source = KafkaSource.<Transfer>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(inputTopic)
                .setGroupId("transfers-" + outputPrefix)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(new TransferDeserializer())
                .build();

        var watermarks = WatermarkStrategy.<Transfer>forBoundedOutOfOrderness(Duration.ofSeconds(1))
                .withIdleness(Duration.ofMinutes(1));
        var uniqueTransfers = env.fromSource(source, watermarks, "Transfers")
                .keyBy(transfer -> transfer.id)
                .process(new TransferDeduplicator())
                .name("Deduplicate transfers");

        uniqueTransfers.getSideOutput(TransferDeduplicator.DUPLICATES)
                .sinkTo(kafkaSink(bootstrap, outputPrefix + ".duplicates", exactlyOnce,
                        transfer -> transfer.id, transfer -> transfer.value))
                .name("Write duplicates");

        var entries = uniqueTransfers.flatMap(new CreateLedgerEntries())
                .name("Create ledger entries");
        entries.sinkTo(kafkaSink(bootstrap, outputPrefix + ".ledger", exactlyOnce,
                        entry -> entry.account, LedgerEntry::ledgerValue))
                .name("Write ledger");

        var balances = entries.keyBy(entry -> entry.account)
                .process(new BalanceCalculator())
                .name("Calculate balances");
        balances.sinkTo(kafkaSink(bootstrap, outputPrefix + ".balances", exactlyOnce,
                        balance -> balance.f0, balance -> balance.f1.toString()))
                .name("Write balances");

        env.execute("transfers-" + outputPrefix);
    }

    private static <T> KafkaSink<T> kafkaSink(String bootstrap, String topic, boolean exactlyOnce,
                                              SerializableFunction<T, String> key,
                                              SerializableFunction<T, String> value) {
        var sink = KafkaSink.<T>builder()
                .setBootstrapServers(bootstrap)
                .setRecordSerializer((record, context, timestamp) -> new ProducerRecord<>(
                        topic, key.apply(record).getBytes(UTF_8), value.apply(record).getBytes(UTF_8)))
                .setDeliveryGuarantee(exactlyOnce
                        ? DeliveryGuarantee.EXACTLY_ONCE : DeliveryGuarantee.AT_LEAST_ONCE);
        if (exactlyOnce) {
            sink.setTransactionalIdPrefix(topic + "-")
                    .setProperty("transaction.timeout.ms", "600000");
        }
        return sink.build();
    }
}
