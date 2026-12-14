package dev.outboxtemplate.outbox;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.kagkarlsson.scheduler.SchedulerClient;
import com.github.kagkarlsson.scheduler.boot.config.DbSchedulerOverrides;
import com.github.kagkarlsson.scheduler.serializer.JacksonSerializer;
import com.github.kagkarlsson.scheduler.serializer.Serializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;

import javax.sql.DataSource;
import java.time.Duration;

/**
 * Production wiring for db-scheduler:
 *   1. Dedicated private ObjectMapper + JacksonSerializer (immune to host-app Jackson config like SNAKE_CASE).
 *   2. TransactionAwareDataSourceProxy lets `transactionalSchedulerClient` join Spring @Transactional atomically.
 *   3. Typed `outbox.*` configuration properties bound from application.yml / env vars.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(OutboxConfig.Properties.class)
public class OutboxConfig {

    /**
     * {@code maxAttempts} counts total attempts (1 initial + {@code maxAttempts - 1} retries).
     * Defaults (8 attempts, 30s base, 30m cap with Equal Jitter: 30s -> 1m -> 2m -> 4m -> 8m -> 16m -> 30m)
     * give a ~31-62m (~46m avg) self-healing window before parking in DLQ.
     */
    @ConfigurationProperties(prefix = "outbox")
    public record Properties(
            @DefaultValue("8") int maxAttempts,
            @DefaultValue("30s") Duration retryBaseDelay,
            @DefaultValue("30m") Duration retryMaxDelay
    ) {
    }

    /**
     * Overrides db-scheduler's default binary Java serializer with refactor-safe JSON using a dedicated
     * ObjectMapper (NOT Spring's app-wide bean) so host-app Jackson changes (e.g. SNAKE_CASE) never break stored payloads.
     */
    @Bean
    public Serializer dbSchedulerSerializer() {
        ObjectMapper outboxMapper = new ObjectMapper()
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        return new JacksonSerializer(outboxMapper);
    }

    @Bean
    public DbSchedulerOverrides dbSchedulerOverrides(Serializer dbSchedulerSerializer) {
        return DbSchedulerOverrides.builder()
                .serializer(dbSchedulerSerializer)
                .build();
    }

    /**
     * Wraps DataSource in TransactionAwareDataSourceProxy so SchedulerClient reuses the active
     * Spring @Transactional JDBC connection (guaranteeing rollback cancels `scheduled_tasks` writes).
     */
    @Bean
    @Qualifier("transactionalSchedulerClient")
    public SchedulerClient transactionalSchedulerClient(DataSource dataSource, Serializer dbSchedulerSerializer) {
        return SchedulerClient.Builder.create(new TransactionAwareDataSourceProxy(dataSource))
                .serializer(dbSchedulerSerializer)
                .build();
    }
}
