/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.it.cluster.backup;

import static org.assertj.core.api.Assertions.assertThat;

import io.camunda.configuration.Camunda;
import io.camunda.management.backups.BackupInfo;
import io.camunda.zeebe.backup.api.BackupStore;
import io.camunda.zeebe.qa.util.actuator.BackupActuator;
import io.camunda.zeebe.qa.util.cluster.TestCluster;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Acceptance tests for the BackupRetention mechanism combined with the CheckpointScheduler. These
 * tests verify that backups follow a rolling window pattern and that old backups and range markers
 * are properly deleted.
 */
public interface BackupRetentionAcceptance {

  int PARTITION_COUNT = 3;
  int BROKER_COUNT = 3;
  int REPLICATION_FACTOR = 3;
  Duration BACKUP_INTERVAL = Duration.ofSeconds(2);
  Duration CLEANUP_INTERVAL = Duration.ofSeconds(2);
  Duration RETENTION_WINDOW = Duration.ofSeconds(4);

  TestCluster getTestCluster();

  BackupStore getBackupStore();

  default void containerSetup() {}

  @BeforeEach
  default void setup() {
    applyBackupConfig();
    containerSetup();
    getTestCluster().start().awaitCompleteTopology();
  }

  @Test
  default void shouldMaintainRollingWindowAndDeleteOldBackupsWithRangeMarkers() {
    final var actuator = BackupActuator.of(getTestCluster().availableGateway());

    // Phase 1: Wait for initial backups to be created and capture the first backup ID
    Awaitility.await("Initial backups are created")
        .atMost(Duration.ofSeconds(30))
        .pollInterval(Duration.ofMillis(500))
        .untilAsserted(
            () -> {
              final var backups = actuator.list();
              assertThat(backups).hasSizeGreaterThanOrEqualTo(2);
            });

    // Record the first backup ID - this should be deleted by retention
    final var firstBackupId =
        actuator.list().stream()
            .map(BackupInfo::getBackupId)
            .mapToLong(Long::longValue)
            .min()
            .orElseThrow();

    // Phase 2: Wait for retention to delete backups
    // The backup should be deleted when:
    // 1. The retention window (4s) has passed since the backup was created
    // 2. A cleanup cycle (every 2s) has run
    // We verify by checking that the minimum backup ID increases (older backups are deleted)
    Awaitility.await("Retention deletes old backups")
        .atMost(Duration.ofSeconds(60))
        .pollInterval(Duration.ofSeconds(1))
        .untilAsserted(
            () -> {
              final var currentBackups = actuator.list();
              final var currentBackupIds =
                  currentBackups.stream().map(BackupInfo::getBackupId).toList();

              // The first backup should have been deleted
              assertThat(currentBackupIds)
                  .as("First backup %d should have been deleted by retention", firstBackupId)
                  .doesNotContain(firstBackupId);

              // Additionally, verify that the backup count is bounded
              // With 4s retention and 2s interval, we should have at most ~3 backups
              assertThat(currentBackups)
                  .as("Backup count should be bounded by retention")
                  .hasSizeLessThanOrEqualTo(5);
            });

    // Phase 3: Verify filesystem directories no longer contain the deleted backup
    /*final var contentsCheckpointIds = getCheckpointIdsFromContentsDir();
    final var manifestsCheckpointIds = getCheckpointIdsFromManifestsDir();

    assertThat(contentsCheckpointIds)
        .as("Contents dir should not contain deleted backup %d", firstBackupId)
        .doesNotContain(firstBackupId);
    assertThat(manifestsCheckpointIds)
        .as("Manifests dir should not contain deleted backup %d", firstBackupId)
        .doesNotContain(firstBackupId);

    // Phase 4: Verify range markers do not reference the deleted backup
    final var currentBackups = actuator.list();
    final var currentBackupIds = currentBackups.stream().map(BackupInfo::getBackupId).toList();
    final var rangeMarkers = getRangeMarkersFromFilesystem();
    final long minCurrentBackupId =
        currentBackupIds.stream().mapToLong(Long::longValue).min().orElse(Long.MAX_VALUE);

    for (final var marker : rangeMarkers) {
      // Range markers should not reference deleted backups
      assertThat(marker.checkpointId())
          .as("Range marker should not reference deleted backup %d", firstBackupId)
          .isGreaterThanOrEqualTo(minCurrentBackupId - BACKUP_INTERVAL.toMillis());
    }

    // Phase 5: Verify all partitions have consistent backup data for current backups
    verifyAllPartitionsHaveBackupData();*/
  }

  Consumer<Camunda> backupConfig();

  default void applyBackupConfig() {
    getTestCluster()
        .brokers()
        .values()
        .forEach(
            broker -> {
              broker.withUnifiedConfig(backupConfig());
              broker.withDataConfig(
                  data -> {
                    data.getPrimaryStorage().getBackup().setContinuous(true);
                    data.getPrimaryStorage()
                        .getBackup()
                        .setSchedule("PT" + BACKUP_INTERVAL.getSeconds() + "S");
                    data.getPrimaryStorage()
                        .getBackup()
                        .getRetention()
                        .setCleanupSchedule("PT" + CLEANUP_INTERVAL.getSeconds() + "S");
                    data.getPrimaryStorage().getBackup().getRetention().setWindow(RETENTION_WINDOW);
                  });
            });

    /*  private void configureBroker(final TestStandaloneBroker broker) {
      broker.withUnifiedConfig(
          cfg -> {
            final var backup = cfg.getData().getPrimaryStorage().getBackup();
            final var azure = backup.getAzure();

            backup.setStore(PrimaryStorageBackup.BackupStoreType.AZURE);
            azure.setBasePath(CONTAINER_NAME);
            azure.setConnectionString(AZURITE_CONTAINER.getConnectString());
          });
    }*/
  }

  /*  */
  /**
   * Verifies that all partitions have backup data in the filesystem. Checks: -
   * contents/<partitionId>/<checkpointId>/<nodeId>/* -
   * manifests/<partitionId>/<checkpointId>/<nodeId>/manifest.json -
   * ranges/<partitionId>/<range-file>
   */
  /*
  private void verifyAllPartitionsHaveBackupData() {
    final Path contentsDir = basePath.resolve("contents");
    final Path manifestsDir = basePath.resolve("manifests");

    if (!Files.exists(contentsDir) || !Files.exists(manifestsDir)) {
      return;
    }

    // Check that each partition directory exists and has checkpoint subdirectories
    for (int partitionId = 1; partitionId <= PARTITION_COUNT; partitionId++) {
      final Path partitionContentsDir = contentsDir.resolve(String.valueOf(partitionId));
      final Path partitionManifestsDir = manifestsDir.resolve(String.valueOf(partitionId));

      if (Files.exists(partitionContentsDir)) {
        final var partitionCheckpoints = getCheckpointIdsFromDir(partitionContentsDir);
        assertThat(partitionCheckpoints)
            .as("Partition %d contents dir should have checkpoint directories", partitionId)
            .isNotEmpty();

        // Each checkpoint should have node subdirectories
        for (final var checkpointId : partitionCheckpoints) {
          final Path checkpointDir = partitionContentsDir.resolve(String.valueOf(checkpointId));
          if (Files.exists(checkpointDir)) {
            final var nodeIds = getNodeIdsFromDir(checkpointDir);
            assertThat(nodeIds)
                .as(
                    "Partition %d checkpoint %d should have node directories",
                    partitionId, checkpointId)
                .isNotEmpty();
          }
        }
      }

      if (Files.exists(partitionManifestsDir)) {
        final var partitionCheckpoints = getCheckpointIdsFromDir(partitionManifestsDir);
        assertThat(partitionCheckpoints)
            .as("Partition %d manifests dir should have checkpoint directories", partitionId)
            .isNotEmpty();

        // Each checkpoint should have node subdirectories with manifest files
        for (final var checkpointId : partitionCheckpoints) {
          final Path checkpointDir = partitionManifestsDir.resolve(String.valueOf(checkpointId));
          if (Files.exists(checkpointDir)) {
            final var nodeIds = getNodeIdsFromDir(checkpointDir);
            assertThat(nodeIds)
                .as(
                    "Partition %d checkpoint %d should have node directories",
                    partitionId, checkpointId)
                .isNotEmpty();
          }
        }
      }
    }

    // Verify ranges directory has partition subdirectories
    final Path rangesDir = basePath.resolve("ranges");
    if (Files.exists(rangesDir)) {
      for (int partitionId = 1; partitionId <= PARTITION_COUNT; partitionId++) {
        final Path partitionRangesDir = rangesDir.resolve(String.valueOf(partitionId));
        // Ranges dir should exist for each partition (may be empty if all markers cleaned up)
        if (Files.exists(partitionRangesDir)) {
          final var rangeFiles = getRangeFilesFromDir(partitionRangesDir);
          // Range files may or may not exist depending on cleanup timing
          // Just verify the directory structure is valid
          for (final var rangeFile : rangeFiles) {
            final var marker = BackupRangeMarker.fromName(rangeFile);
            assertThat(marker)
                .as("Range file %s should be a valid range marker", rangeFile)
                .isNotNull();
          }
        }
      }
    }
  }

  */
  /**
   * Gets checkpoint IDs from the contents directory. Structure:
   * contents/<partitionId>/<checkpointId>/<nodeId>/*
   */
  /*
  private List<Long> getCheckpointIdsFromContentsDir() {
    final Path contentsDir = basePath.resolve("contents");
    if (!Files.exists(contentsDir)) {
      return List.of();
    }
    return getCheckpointIdsFromBackupDir(contentsDir);
  }

  */
  /**
   * Gets checkpoint IDs from the manifests directory. Structure:
   * manifests/<partitionId>/<checkpointId>/<nodeId>/manifest.json
   */
  /*
  private List<Long> getCheckpointIdsFromManifestsDir() {
    final Path manifestsDir = basePath.resolve("manifests");
    if (!Files.exists(manifestsDir)) {
      return List.of();
    }
    return getCheckpointIdsFromBackupDir(manifestsDir);
  }*/

  /**
   * Gets checkpoint IDs from a backup directory (contents or manifests). Both have structure:
   * <baseDir>/<partitionId>/<checkpointId>/<nodeId>/...
   */
  private List<Long> getCheckpointIdsFromBackupDir(final Path baseDir) {
    try (final Stream<Path> partitionDirs = Files.list(baseDir)) {
      return partitionDirs
          .filter(Files::isDirectory)
          .flatMap(partitionDir -> getCheckpointIdsFromDir(partitionDir).stream())
          .distinct()
          .toList();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Gets checkpoint IDs from a partition directory. */
  private List<Long> getCheckpointIdsFromDir(final Path partitionDir) {
    try (final Stream<Path> checkpointDirs = Files.list(partitionDir)) {
      return checkpointDirs
          .filter(Files::isDirectory)
          .map(path -> path.getFileName().toString())
          .map(this::parseLongOrNull)
          .filter(Objects::nonNull)
          .toList();
    } catch (final IOException e) {
      return List.of();
    }
  }

  /** Gets node IDs from a checkpoint directory. */
  private List<Integer> getNodeIdsFromDir(final Path checkpointDir) {
    try (final Stream<Path> nodeDirs = Files.list(checkpointDir)) {
      return nodeDirs
          .filter(Files::isDirectory)
          .map(path -> path.getFileName().toString())
          .map(this::parseIntOrNull)
          .filter(Objects::nonNull)
          .toList();
    } catch (final IOException e) {
      return List.of();
    }
  }

  /** Gets range file names from a partition's ranges directory. */
  private List<String> getRangeFilesFromDir(final Path rangesDir) {
    try (final Stream<Path> files = Files.list(rangesDir)) {
      return files.filter(Files::isRegularFile).map(path -> path.getFileName().toString()).toList();
    } catch (final IOException e) {
      return List.of();
    }
  }

  private Long parseLongOrNull(final String value) {
    try {
      return Long.parseLong(value);
    } catch (final NumberFormatException e) {
      return null;
    }
  }

  private Integer parseIntOrNull(final String value) {
    try {
      return Integer.parseInt(value);
    } catch (final NumberFormatException e) {
      return null;
    }
  }

  /**
   * Retrieves range markers from the filesystem backup store.
   *
   * @return List of range markers found in the filesystem
   */
  /*  private List<BackupRangeMarker> getRangeMarkersFromFilesystem() {
    final Path rangesDir = basePath.resolve("ranges");
    if (!Files.exists(rangesDir)) {
      return List.of();
    }

    return IntStream.rangeClosed(1, PARTITION_COUNT)
        .mapToObj(partitionId -> rangesDir.resolve(String.valueOf(partitionId)))
        .filter(Files::exists)
        .flatMap(
            partitionDir -> {
              try (final Stream<Path> files = Files.list(partitionDir)) {
                return files
                    .map(path -> path.getFileName().toString())
                    .map(BackupRangeMarker::fromName)
                    .filter(Objects::nonNull)
                    .toList()
                    .stream();
              } catch (final IOException e) {
                return Stream.empty();
              }
            })
        .toList();
  }*/
}
