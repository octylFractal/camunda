/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.it.cluster.backup;

import io.camunda.configuration.Camunda;
import io.camunda.configuration.PrimaryStorageBackup;
import io.camunda.zeebe.backup.api.BackupStore;
import io.camunda.zeebe.backup.azure.AzureBackupConfig;
import io.camunda.zeebe.backup.azure.AzureBackupStore;
import io.camunda.zeebe.qa.util.cluster.TestCluster;
import io.camunda.zeebe.qa.util.junit.ZeebeIntegration;
import io.camunda.zeebe.qa.util.junit.ZeebeIntegration.TestZeebe;
import io.camunda.zeebe.test.testcontainers.AzuriteContainer;
import io.camunda.zeebe.test.util.testcontainers.ContainerLogsDumper;
import java.time.Duration;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
@ZeebeIntegration
public class AzureBackupRetentionAcceptanceIT implements BackupRetentionAcceptance {

  @Container private static final AzuriteContainer AZURITE_CONTAINER = new AzuriteContainer();
  private static final String CONTAINER_NAME = RandomStringUtils.randomAlphabetic(10).toLowerCase();

  @RegisterExtension
  @SuppressWarnings("unused")
  final ContainerLogsDumper logsWatcher =
      new ContainerLogsDumper(() -> Map.of("azurite", AZURITE_CONTAINER));

  @TestZeebe(autoStart = false)
  private final TestCluster cluster =
      TestCluster.builder()
          .withBrokersCount(BROKER_COUNT)
          .withGatewaysCount(1)
          .withReplicationFactor(REPLICATION_FACTOR)
          .withPartitionsCount(PARTITION_COUNT)
          .withEmbeddedGateway(false)
          .withGatewayConfig(
              g -> {
                final var membership = g.unifiedConfig().getCluster().getMembership();
                membership.setProbeInterval(Duration.ofMillis(100));
                membership.setFailureTimeout(Duration.ofSeconds(2));
              })
          .build();

  private BackupStore store;

  @BeforeEach
  void configureBrokersAndStartCluster() {
    final AzureBackupConfig config =
        new AzureBackupConfig.Builder()
            .withConnectionString(AZURITE_CONTAINER.getConnectString())
            .withContainerName(CONTAINER_NAME)
            .build();
    store = AzureBackupStore.of(config);

    // we have to configure the cluster here, after azurite is started, as otherwise we won't have
    // access to the exposed port
    /*    cluster.brokers().values().forEach(this::configureBroker);
    cluster.start().awaitCompleteTopology();*/
    /*cluster
        .brokers()
        .values()
        .forEach(
            broker ->
                broker.withUnifiedConfig(
                    cfg -> {
                      final var backup = cfg.getData().getPrimaryStorage().getBackup();
                      backup.setStore(PrimaryStorageBackup.BackupStoreType.FILESYSTEM);

                      final var config = new Filesystem();
                      config.setBasePath(basePath.toAbsolutePath().toString());
                      backup.setFilesystem(config);
                      backup.setContinuous(true);

                      // Backup every 2 seconds
                      backup.setSchedule("PT" + BACKUP_INTERVAL.toSeconds() + "S");
                      // Cleanup every 2 seconds
                      backup
                          .getRetention()
                          .setCleanupSchedule("PT" + CLEANUP_INTERVAL.toSeconds() + "S");
                      // Retain backups for 4 seconds
                      backup.getRetention().setWindow(RETENTION_WINDOW);
                    }));

    cluster.start().awaitCompleteTopology();*/
  }

  @Override
  public TestCluster getTestCluster() {
    return cluster;
  }

  @Override
  public BackupStore getBackupStore() {
    return store;
  }

  @Override
  public Consumer<Camunda> backupConfig() {
    return cfg -> {
      final var backup = cfg.getData().getPrimaryStorage().getBackup();
      final var azure = backup.getAzure();

      backup.setStore(PrimaryStorageBackup.BackupStoreType.AZURE);
      azure.setBasePath(CONTAINER_NAME);
      azure.setConnectionString(AZURITE_CONTAINER.getConnectString());
    };
  }
}
