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
package org.apache.polaris.admintool;

import jakarta.inject.Inject;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.entity.CatalogEntity;
import org.apache.polaris.core.persistence.BasePersistence;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.SoftDeletedTableExpiration;
import picocli.CommandLine;

@CommandLine.Command(
    name = "expire-soft-deleted-tables",
    mixinStandardHelpOptions = true,
    description =
        "Permanently delete Iceberg tables whose soft-delete hold has expired. Names stay reserved"
            + " until this command runs.")
public class ExpireSoftDeletedTablesCommand extends BaseMetaStoreCommand {

  @Inject Clock clock;

  @CommandLine.Option(
      names = {"-r", "--realm"},
      paramLabel = "<realm>",
      required = true,
      description = "The name of a realm to scan.")
  List<String> realms;

  @CommandLine.Option(
      names = {"-c", "--catalog"},
      paramLabel = "<catalog>",
      description =
          "Limit expiry to one catalog in a single realm. Requires exactly one -r/--realm. When"
              + " omitted, every INTERNAL catalog in each realm is scanned.")
  String catalog;

  @Override
  public Integer call() {
    try {
      if (catalog != null && realms.size() != 1) {
        spec.commandLine()
            .getErr()
            .println(
                "Error: -c/--catalog requires exactly one -r/--realm (the same catalog name in"
                    + " another realm is a different catalog).");
        return EXIT_CODE_USAGE;
      }

      boolean anyFailure = false;
      SoftDeletedTableExpiration expiration = new SoftDeletedTableExpiration();
      Instant asOf = clock.instant();
      for (String realm : realms) {
        RealmContext realmContext = () -> realm;
        PolarisMetaStoreManager metaStoreManager =
            metaStoreManagerFactory.getOrCreateMetaStoreManager(realmContext);
        BasePersistence session = metaStoreManagerFactory.getOrCreateSession(realmContext);
        PolarisCallContext callCtx = new PolarisCallContext(realmContext, session);

        List<CatalogEntity> catalogs = expiration.listInternalCatalogs(metaStoreManager, callCtx);
        SoftDeletedTableExpiration.Summary realmSummary =
            SoftDeletedTableExpiration.Summary.empty();
        int catalogsScanned = 0;
        for (CatalogEntity catalogEntity : catalogs) {
          if (catalog != null && !catalog.equals(catalogEntity.getName())) {
            continue;
          }
          catalogsScanned++;
          spec.commandLine()
              .getOut()
              .printf(
                  "Realm %s: expiring soft-deleted tables in catalog %s (asOf=%s)...%n",
                  realm, catalogEntity.getName(), asOf);
          SoftDeletedTableExpiration.Summary catalogSummary =
              expiration.expireCatalog(metaStoreManager, callCtx, catalogEntity, asOf);
          realmSummary = realmSummary.plus(catalogSummary);
          spec.commandLine()
              .getOut()
              .printf(
                  "Realm %s / catalog %s: expired %d, skipped %d, failed %d.%n",
                  realm,
                  catalogEntity.getName(),
                  catalogSummary.expired(),
                  catalogSummary.skipped(),
                  catalogSummary.failed());
          if (catalogSummary.failed() > 0) {
            anyFailure = true;
          }
        }
        if (catalog != null && catalogsScanned == 0) {
          spec.commandLine()
              .getOut()
              .printf(
                  "Realm %s: catalog %s not found among INTERNAL catalogs; nothing expired.%n",
                  realm, catalog);
        }
        spec.commandLine()
            .getOut()
            .printf(
                "Realm %s: expired %d, skipped %d, failed %d across %d catalog(s).%n",
                realm,
                realmSummary.expired(),
                realmSummary.skipped(),
                realmSummary.failed(),
                catalogsScanned);
      }
      if (anyFailure) {
        spec.commandLine().getErr().println("Expiry encountered errors during operation.");
        return EXIT_CODE_EXPIRE_ERROR;
      }
      spec.commandLine().getOut().println("Expiry completed successfully.");
      return 0;
    } catch (Exception e) {
      e.printStackTrace(spec.commandLine().getErr());
      spec.commandLine().getErr().println("Expiry encountered errors during operation.");
      return EXIT_CODE_EXPIRE_ERROR;
    }
  }
}
