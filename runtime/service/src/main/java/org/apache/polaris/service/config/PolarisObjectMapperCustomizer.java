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
package org.apache.polaris.service.config;

import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.module.SimpleModule;
import io.quarkus.jackson.ObjectMapperCustomizer;
import io.quarkus.runtime.configuration.MemorySize;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.RESTSerializers;
import org.apache.polaris.service.http.IcebergJsonProvider;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Configures the {@link ObjectMapper} shared by everything except the Iceberg REST messages, which
 * have their own in {@link IcebergJsonProvider}.
 */
@Singleton
public class PolarisObjectMapperCustomizer implements ObjectMapperCustomizer {

  private static final Logger LOGGER = LoggerFactory.getLogger(PolarisObjectMapperCustomizer.class);

  private final long maxBodySize;

  @Inject
  public PolarisObjectMapperCustomizer(
      @ConfigProperty(name = "quarkus.http.limits.max-body-size") String maxBodySize) {
    this.maxBodySize = MemorySize.of(maxBodySize).asLongValue();
  }

  /**
   * Runs after customizers with the default priority. Jackson prefers the module registered last,
   * and customizers of equal priority, such as the one for Quarkus' generated reflection-free
   * serializers, run in no particular order.
   */
  @Override
  public int priority() {
    return DEFAULT_PRIORITY - 1;
  }

  @Override
  public void customize(ObjectMapper objectMapper) {
    objectMapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    objectMapper.configure(DeserializationFeature.FAIL_ON_TRAILING_TOKENS, true);
    // Responses of the generic table and policy APIs contain these two Iceberg types.
    objectMapper.registerModule(
        new SimpleModule()
            .addSerializer(Namespace.class, new RESTSerializers.NamespaceSerializer())
            .addDeserializer(Namespace.class, new Serializers.NamespaceDeserializer())
            .addSerializer(TableIdentifier.class, new RESTSerializers.TableIdentifierSerializer())
            .addDeserializer(TableIdentifier.class, new Serializers.TableIdentifierDeserializer()));
    Serializers.registerSerializers(objectMapper);
    objectMapper
        .getFactory()
        .setStreamReadConstraints(
            StreamReadConstraints.builder().maxDocumentLength(maxBodySize).build());
    LOGGER.info("Limiting request body size to {} bytes", maxBodySize);
  }
}
