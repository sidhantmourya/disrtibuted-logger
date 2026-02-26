package com.example.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.connector.elasticsearch.sink.Elasticsearch7SinkBuilder;
import org.apache.flink.connector.elasticsearch.sink.ElasticsearchSink;
import org.apache.http.HttpHost;
import org.elasticsearch.client.Requests;
import org.elasticsearch.common.xcontent.XContentType;

public class LogProcessorJob {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        String kafkaBootstrapServers = "kafka:9092";

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(kafkaBootstrapServers)
                .setTopics("app-logs")
                .setGroupId("flink-log-processor")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> stream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source");

        ObjectMapper mapper = new ObjectMapper();

        DataStream<String> enrichedIds = stream.map(new MapFunction<String, String>() {
            @Override
            public String map(String value) throws Exception {
                try {
                    JsonNode node = mapper.readTree(value);
                    if (node.isObject()) {
                        com.fasterxml.jackson.databind.node.ObjectNode objectNode = (com.fasterxml.jackson.databind.node.ObjectNode) node;
                        if (objectNode.has("message")) {
                            objectNode.put("message", "Enriched: " + objectNode.get("message").asText());
                        }
                        return mapper.writeValueAsString(objectNode);
                    }
                } catch (Exception e) {
                    com.fasterxml.jackson.databind.node.ObjectNode errorNode = mapper.createObjectNode();
                    errorNode.put("message", "Parse Error: " + value);
                    errorNode.put("raw", value);
                    return mapper.writeValueAsString(errorNode);
                }
                // Fallback for non-object nodes or other cases
                com.fasterxml.jackson.databind.node.ObjectNode fallbackNode = mapper.createObjectNode();
                fallbackNode.put("message", value);
                return mapper.writeValueAsString(fallbackNode);
            }
        });

        enrichedIds.print();

        ElasticsearchSink<String> esSink = new Elasticsearch7SinkBuilder<String>()
                .setBulkFlushMaxActions(1)
                .setHosts(new HttpHost("elasticsearch", 9200, "http"))
                .setEmitter((element, runtimeContext, indexer) -> {
                    indexer.add(Requests.indexRequest()
                            .index("logs")
                            .source(element, XContentType.JSON));
                })
                .build();

        enrichedIds.sinkTo(esSink);

        env.execute("Distributed Log Processor");
    }
}
