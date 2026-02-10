package com.batch.count.health;

import com.batch.count.clickhouse.ClickHouseRepository;
import com.batch.count.mariadb.MariaDbRepository;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.health.HealthCheck;
import org.eclipse.microprofile.health.HealthCheckResponse;
import org.eclipse.microprofile.health.HealthCheckResponseBuilder;
import org.eclipse.microprofile.health.Liveness;

@Liveness
@ApplicationScoped
public class AppHealthCheck implements HealthCheck {

    @Inject
    ClickHouseRepository clickHouseRepo;

    @Inject
    MariaDbRepository mariaDbRepo;

    @Override
    public HealthCheckResponse call() {
        HealthCheckResponseBuilder builder = HealthCheckResponse.named("batch-count-app");

        try {
            boolean clickHouseUp = clickHouseRepo.ping();
            boolean mariaDbUp = mariaDbRepo.ping();

            builder.withData("clickhouse", clickHouseUp ? "UP" : "DOWN")
                   .withData("mariadb", mariaDbUp ? "UP" : "DOWN");

            if (clickHouseUp && mariaDbUp) {
                return builder.up().build();
            } else {
                return builder.down().build();
            }
        } catch (Exception e) {
            return builder.down()
                .withData("error", e.getMessage())
                .build();
        }
    }
}
