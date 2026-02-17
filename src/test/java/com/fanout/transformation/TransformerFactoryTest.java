package com.fanout.transformation;

import com.fanout.factory.TransformerFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link TransformerFactory} — validates strategy registration
 * and correct lookup by sink type.
 */
class TransformerFactoryTest {

    private TransformerFactory factory;

    @BeforeEach
    void setUp() {
        factory = new TransformerFactory();
    }

    @Test
    @DisplayName("Factory returns RestTransformer for sink type 'rest'")
    void testGetRestStrategy() {
        TransformationStrategy strategy = factory.getStrategy("rest");
        assertNotNull(strategy);
        assertInstanceOf(RestTransformer.class, strategy);
    }

    @Test
    @DisplayName("Factory returns GrpcTransformer for sink type 'grpc'")
    void testGetGrpcStrategy() {
        TransformationStrategy strategy = factory.getStrategy("grpc");
        assertNotNull(strategy);
        assertInstanceOf(GrpcTransformer.class, strategy);
    }

    @Test
    @DisplayName("Factory returns MqTransformer for sink type 'mq'")
    void testGetMqStrategy() {
        TransformationStrategy strategy = factory.getStrategy("mq");
        assertNotNull(strategy);
        assertInstanceOf(MqTransformer.class, strategy);
    }

    @Test
    @DisplayName("Factory returns WideDbTransformer for sink type 'wideDb'")
    void testGetWideDbStrategy() {
        TransformationStrategy strategy = factory.getStrategy("wideDb");
        assertNotNull(strategy);
        assertInstanceOf(WideDbTransformer.class, strategy);
    }

    @Test
    @DisplayName("Factory throws IllegalArgumentException for unknown sink type")
    void testGetUnknownStrategyThrows() {
        assertThrows(IllegalArgumentException.class, () -> factory.getStrategy("unknown"));
    }
}
