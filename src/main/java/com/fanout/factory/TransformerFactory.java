package com.fanout.factory;

import com.fanout.transformation.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Factory that creates and registers all {@link TransformationStrategy} implementations.
 *
 * <p>Maintains an internal registry {@code Map<String, TransformationStrategy>} keyed by
 * sink type identifier. All four strategies are pre-registered at construction time.</p>
 */
public class TransformerFactory {

    private static final Logger logger = LoggerFactory.getLogger(TransformerFactory.class);
    private final Map<String, TransformationStrategy> registry = new ConcurrentHashMap<>();

    /**
     * Constructs the factory and registers all built-in transformation strategies.
     */
    public TransformerFactory() {
        register(new RestTransformer());
        register(new GrpcTransformer());
        register(new MqTransformer());
        register(new WideDbTransformer());
        logger.info("TransformerFactory initialized with {} strategies: {}",
                registry.size(), registry.keySet());
    }

    /**
     * Registers a transformation strategy in the internal registry.
     *
     * @param strategy the strategy to register
     */
    private void register(TransformationStrategy strategy) {
        registry.put(strategy.getSinkType(), strategy);
    }

    /**
     * Retrieves the transformation strategy for the given sink type.
     *
     * @param sinkType the sink type identifier (e.g., "rest", "grpc", "mq", "wideDb")
     * @return the matching transformation strategy
     * @throws IllegalArgumentException if no strategy is registered for the sink type
     */
    public TransformationStrategy getStrategy(String sinkType) {
        TransformationStrategy strategy = registry.get(sinkType);
        if (strategy == null) {
            throw new IllegalArgumentException("No transformation strategy registered for sink: " + sinkType);
        }
        return strategy;
    }
}
