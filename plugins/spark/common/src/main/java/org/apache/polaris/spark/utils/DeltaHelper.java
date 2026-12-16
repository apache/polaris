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
package org.apache.polaris.spark.utils;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.Map;
import org.apache.iceberg.common.DynConstructors;
import org.apache.polaris.spark.PolarisSparkCatalog;
import org.apache.spark.sql.connector.catalog.DelegatingCatalogExtension;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Helper class for integrating Delta table functionality with Polaris Spark Catalog.
 *
 * <p>This class is responsible for dynamically loading and configuring a Delta Catalog
 * implementation to work with Polaris. It sets up the Delta Catalog as a delegating catalog
 * extension with Polaris Spark Catalog as the delegate, enabling Delta table operations through
 * Polaris.
 *
 * <p>The class uses reflection to configure the Delta Catalog to behave identically to Unity
 * Catalog, as the current Delta Catalog implementation is hardcoded for Unity Catalog. This is a
 * temporary workaround until Delta extends support for other catalog implementations (see
 * https://github.com/delta-io/delta/issues/4306).
 */
public class DeltaHelper {
  private static final Logger LOG = LoggerFactory.getLogger(DeltaHelper.class);

  public static final String DELTA_CATALOG_IMPL_KEY = "delta-catalog-impl";
  private static final String DEFAULT_DELTA_CATALOG_CLASS =
      "org.apache.spark.sql.delta.catalog.DeltaCatalog";

  private static final String DELTA_REST_API_ENABLED_KEY = "deltaRestApi.enabled";

  private TableCatalog deltaCatalog = null;
  private String deltaCatalogImpl = DEFAULT_DELTA_CATALOG_CLASS;
  private final CaseInsensitiveStringMap options;

  public DeltaHelper(CaseInsensitiveStringMap options) {
    this.options = options;
    if (options.get(DELTA_CATALOG_IMPL_KEY) != null) {
      this.deltaCatalogImpl = options.get(DELTA_CATALOG_IMPL_KEY);
    }
  }

  /**
   * Reflective handles on {@code isUnityCatalog} of the Delta catalog class, resolved once. {@code
   * lazyCompute} is null when the class has no lazy compute method for it.
   */
  private record IsUnityCatalogAccess(Method lazyCompute, Field field) {}

  private volatile DynConstructors.Ctor<TableCatalog> deltaCatalogCtor = null;
  private volatile IsUnityCatalogAccess isUnityCatalogAccess = null;

  /** Returns the Delta catalog shared by all operations, with the given delegate. */
  public TableCatalog loadDeltaCatalog(PolarisSparkCatalog polarisSparkCatalog) {
    if (this.deltaCatalog == null) {
      this.deltaCatalog = createDeltaCatalog(polarisSparkCatalog);
    }
    return this.deltaCatalog;
  }

  /**
   * Creates a new Delta catalog with the given delegate. Unlike {@link #loadDeltaCatalog}, the
   * result is not cached, so each caller gets a Delta catalog that calls back its own delegate.
   */
  public TableCatalog createDeltaCatalog(PolarisSparkCatalog polarisSparkCatalog) {
    TableCatalog catalog;
    try {
      catalog = deltaCatalogCtor().newInstance();
    } catch (ClassCastException e) {
      throw new IllegalArgumentException(
          String.format(
              "Cannot initialize Delta Catalog, %s does not implement Table Catalog.",
              deltaCatalogImpl),
          e);
    }

    // Delta 4.3+ reads the options passed to initialize() on the first create when
    // isUnityCatalog is true, and fails with a NullPointerException if initialize() was
    // never called. Initialize with the Polaris catalog's name and options, defaulting
    // deltaRestApi.enabled to false unless the user set it, since Polaris is not a
    // Delta REST API endpoint. Read the user's value case-insensitively and write it
    // back under the canonical key: putIfAbsent on the case-sensitive copy would miss
    // a differently-cased key, leaving both keys in the map so Delta reads the
    // default false instead of the user's value.
    Map<String, String> deltaOptions = new HashMap<>(options.asCaseSensitiveMap());
    String restApiEnabled = options.getOrDefault(DELTA_REST_API_ENABLED_KEY, "false");
    deltaOptions.keySet().removeIf(DELTA_REST_API_ENABLED_KEY::equalsIgnoreCase);
    deltaOptions.put(DELTA_REST_API_ENABLED_KEY, restApiEnabled);
    if (Boolean.parseBoolean(restApiEnabled)) {
      LOG.warn(
          "{}=true is not supported with Polaris: the Polaris endpoint does not serve"
              + " the Delta REST API, so Delta operations using it will fail",
          DELTA_REST_API_ENABLED_KEY);
    }
    catalog.initialize(
        polarisSparkCatalog.name(), new CaseInsensitiveStringMap(deltaOptions));

    // set the polaris spark catalog as the delegate catalog of delta catalog
    ((DelegatingCatalogExtension) catalog).setDelegateCatalog(polarisSparkCatalog);

    // We want to behave exactly the same as unity catalog for Delta. However, DeltaCatalog
    // implementation today is hard coded for unity catalog. Following issue is used to track
    // the extension of the usage https://github.com/delta-io/delta/issues/4306.
    // Here, we use reflection to set the isUnityCatalog to true for exactly same behavior as
    // unity catalog for now.
    IsUnityCatalogAccess access = isUnityCatalogAccess(catalog.getClass());
    try {
      // isUnityCatalog is a lazy val, access the compute method for the lazy val
      // make sure the method is triggered before the value is set, otherwise, the
      // value will be overwritten later when the method is triggered.
      if (access.lazyCompute() != null) {
        access.lazyCompute().invoke(catalog);
      }
    } catch (Exception e) {
      throw new RuntimeException("Failed to invoke the lazy compute methods for isUnityCatalog", e);
    }

    try {
      access.field().set(catalog, true);
    } catch (IllegalAccessException e) {
      throw new RuntimeException("Failed to set the isUnityCatalog field", e);
    }
    return catalog;
  }

  private DynConstructors.Ctor<TableCatalog> deltaCatalogCtor() {
    DynConstructors.Ctor<TableCatalog> ctor = this.deltaCatalogCtor;
    if (ctor == null) {
      try {
        ctor = DynConstructors.builder(TableCatalog.class).impl(deltaCatalogImpl).buildChecked();
      } catch (NoSuchMethodException e) {
        throw new IllegalArgumentException(
            String.format(
                "Cannot initialize Delta Catalog %s: %s", deltaCatalogImpl, e.getMessage()),
            e);
      }
      this.deltaCatalogCtor = ctor;
    }
    return ctor;
  }

  private IsUnityCatalogAccess isUnityCatalogAccess(Class<?> deltaCatalogClass) {
    IsUnityCatalogAccess access = this.isUnityCatalogAccess;
    if (access != null) {
      return access;
    }

    // The lookups walk the class hierarchy and match the field by suffix because the bytecode
    // shape of `private lazy val isUnityCatalog` differs across delta version:
    //   * delta < 4.1: declared on the concret leaf class DeltaCatalog. Scala emits the backing
    //     field with its plain name `isUnityCatalog`.
    //     For reference, https://github.com/delta-io/delta/blob/branch-4.0/spark/src/main/scala/org/apache/spark/sql/delta/catalog/DeltaCatalog.scala#L78
    //   * delta >= 4.1: declared on a new base class AbstractDeltaCatalog that is extended by
    //     DeltaCatalog. Scala mangles the backing field to a unique name such as
    //     org$apache$spark$sql$delta$catalog$AbstractDeltaCatalog$$isUnityCatalog.
    //     For reference: https://github.com/delta-io/delta/blob/branch-4.1/spark/src/main/scala/org/apache/spark/sql/delta/catalog/AbstractDeltaCatalog.scala#L86
    Method method = findLazyComputeMethod(deltaCatalogClass, "isUnityCatalog");
    if (method != null) {
      method.setAccessible(true);
    } else {
      LOG.warn("No lazy compute method found for variable isUnityCatalog");
    }

    Field field = findUnityCatalogField(deltaCatalogClass);
    if (field == null) {
      throw new RuntimeException(
          "Failed find the isUnityCatalog field, delta-spark version >= 3.2.1 is required");
    }
    field.setAccessible(true);

    access = new IsUnityCatalogAccess(method, field);
    this.isUnityCatalogAccess = access;
    return access;
  }

  private static Field findUnityCatalogField(Class<?> clazz) {
    for (Class<?> c = clazz; c != null; c = c.getSuperclass()) {
      for (Field f: c.getDeclaredFields()) {
        String name = f.getName();
        if (name.equals("isUnityCatalog") || name.endsWith("$$isUnityCatalog")) {
          return f;
        }
      }
    }
    return null;
  }

  private static Method findLazyComputeMethod(Class<?> clazz, String methodName) {
    String suffix = methodName + "$lzycompute";
    for (Class<?> c = clazz; c != null; c = c.getSuperclass()) {
      for (Method m: c.getDeclaredMethods()) {
        if (m.getParameterCount() == 0 && m.getName().endsWith(suffix)) {
          return m;
        }
      }
    }
    return null;
  }
}
