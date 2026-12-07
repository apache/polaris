/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.polaris.service.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.quarkus.test.junit.QuarkusIntegrationTest;
import io.quarkus.test.junit.TestProfile;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.SupportsStorageCredentials;
import org.apache.polaris.core.storage.StorageAccessProperty;
import org.apache.polaris.core.storage.azure.AzureLocation;
import org.apache.polaris.service.it.env.RestCatalogConfig;
import org.apache.polaris.service.it.test.PolarisRestCatalogAdlsIntegrationTestBase;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@QuarkusIntegrationTest
@TestProfile(CredentialVendingProfile.class)
@EnabledIfEnvironmentVariable(named = "INTEGRATION_TEST_AZURE_PATH", matches = ".+")
@RestCatalogConfig({"header.X-Iceberg-Access-Delegation", "vended-credentials"})
public class RestCatalogAdlsCredentialVendingIT extends PolarisRestCatalogAdlsIntegrationTestBase {

  @Test
  @EnabledIfEnvironmentVariable(named = "INTEGRATION_TEST_AZURE_HIERARCHICAL", matches = "(?i)true")
  void purgeDeletesTableMetadataFiles() throws IOException {
    assumeTrue(new AzureLocation(BASE_LOCATION).isAdls());
    Namespace namespace = Namespace.of("purge_" + UUID.randomUUID().toString().replace("-", ""));
    TableIdentifier identifier = TableIdentifier.of(namespace, "table");
    List<String> metadataLocations = new ArrayList<>();

    try (ResolvingFileIO fileIO = new ResolvingFileIO()) {
      initializeClientFileIO(fileIO);
      fileIO.setConf(new Configuration());
      try {
        catalog().createNamespace(namespace);
        BaseTable table = (BaseTable) catalog().createTable(identifier, SCHEMA);
        metadataLocations.add(table.operations().current().metadataFileLocation());
        var credentials = ((SupportsStorageCredentials) table.io()).credentials();
        assertThat(credentials.size()).as("Polaris should vend one table credential").isEqualTo(1);
        assertThat(credentials.getFirst().prefix()).isEqualTo(table.location());
        String sas =
            credentials
                .getFirst()
                .config()
                .get(StorageAccessProperty.AZURE_SAS_TOKEN_BARE.getPropertyName());
        assertThat(sas).as("Polaris should vend an Azure SAS token").isNotBlank();
        assertThat(Arrays.asList(sas.split("&")).contains("sr=d"))
            .as("The vended SAS should be scoped to the table directory")
            .isTrue();
        table.updateProperties().set("purge-test", "updated").commit();
        metadataLocations.add(table.operations().current().metadataFileLocation());

        assertThat(metadataLocations).doesNotHaveDuplicates();
        for (String metadataLocation : metadataLocations) {
          assertThat(fileIO.newInputFile(metadataLocation).exists()).isTrue();
        }

        assertThat(catalog().dropTable(identifier, true)).isTrue();
        assertThat(catalog().tableExists(identifier)).isFalse();
        Awaitility.await()
            .atMost(Duration.ofSeconds(20))
            .untilAsserted(() -> {
              for (String metadataLocation : metadataLocations) {
                assertThat(fileIO.newInputFile(metadataLocation).exists())
                    .as("Table metadata file %s should be purged", metadataLocation)
                    .isFalse();
              }
            });
      } catch (RuntimeException | AssertionError failure) {
        for (String metadataLocation : metadataLocations) {
          try {
            fileIO.deleteFile(metadataLocation);
            assertThat(fileIO.newInputFile(metadataLocation).exists())
                .as("Failure cleanup should delete table metadata file %s", metadataLocation)
                .isFalse();
          } catch (RuntimeException | AssertionError cleanupFailure) {
            failure.addSuppressed(cleanupFailure);
          }
        }
        throw failure;
      }
    }
  }
}
