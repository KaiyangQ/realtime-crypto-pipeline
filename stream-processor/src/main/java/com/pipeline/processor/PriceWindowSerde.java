package com.pipeline.processor;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

public class PriceWindowSerde implements Serde<PriceWindow> {

    private final ObjectMapper mapper = new ObjectMapper();

    @Override
    public Serializer<PriceWindow> serializer() {
        return (topic, data) -> {
            try {
                return mapper.writeValueAsBytes(data);
            } catch (Exception e) {
                throw new RuntimeException("Failed to serialize PriceWindow", e);
            }
        };
    }

    @Override
    public Deserializer<PriceWindow> deserializer() {
        return (topic, data) -> {
            try {
                return mapper.readValue(data, PriceWindow.class);
            } catch (Exception e) {
                throw new RuntimeException("Failed to deserialize PriceWindow", e);
            }
        };
    }
}
