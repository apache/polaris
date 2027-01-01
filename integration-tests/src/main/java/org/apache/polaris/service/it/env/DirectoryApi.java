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
package org.apache.polaris.service.it.env;

import static jakarta.ws.rs.core.Response.Status.NO_CONTENT;
import static org.assertj.core.api.Assertions.assertThat;

import jakarta.ws.rs.client.Client;
import jakarta.ws.rs.client.Entity;
import jakarta.ws.rs.core.Response;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.polaris.core.rest.NamespaceUtils;
import org.apache.polaris.service.types.CreateDirectoryRequest;
import org.apache.polaris.service.types.Directory;
import org.apache.polaris.service.types.DirectoryScannerConfig;
import org.apache.polaris.service.types.ListDirectoriesResponse;
import org.apache.polaris.service.types.LoadDirectoryResponse;
import org.apache.polaris.service.types.UpdateDirectoryRequest;

/**
 * A simple, non-exhaustive set of helper methods for accessing the directories REST API
 *
 * @see PolarisClient#directoryApi(String)
 */
public class DirectoryApi extends PolarisRestApi {
  DirectoryApi(Client client, PolarisApiEndpoints endpoints, String authToken, URI uri) {
    super(client, endpoints, authToken, uri);
  }

  public void purge(String catalog, Namespace ns) {
    listDirectories(catalog, ns).forEach(t -> dropDirectory(catalog, t));
  }

  /** Lists all the directories of the namespace, following the pages of the response. */
  public List<TableIdentifier> listDirectories(String catalog, Namespace namespace) {
    List<TableIdentifier> identifiers = new ArrayList<>();
    String pageToken = null;
    do {
      ListDirectoriesResponse page =
          listDirectories(
              catalog, namespace, pageToken == null ? Map.of() : Map.of("pageToken", pageToken));
      identifiers.addAll(page.getIdentifiers());
      pageToken = page.getNextPageToken();
    } while (pageToken != null);
    return identifiers;
  }

  /** Lists a page of directories, with the given {@code pageToken} and {@code pageSize}. */
  public ListDirectoriesResponse listDirectories(
      String catalog, Namespace namespace, Map<String, String> queryParams) {
    String ns = NamespaceUtils.joinNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    try (Response res =
        request(
                "polaris/v1/{cat}/namespaces/{ns}/directories",
                Map.of("cat", catalog, "ns", ns),
                queryParams)
            .get()) {
      assertThat(res.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      return res.readEntity(ListDirectoriesResponse.class);
    }
  }

  public void dropDirectory(String catalog, TableIdentifier id) {
    String ns =
        NamespaceUtils.joinNamespace(id.namespace(), NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    try (Response res =
        request(
                "polaris/v1/{cat}/namespaces/{ns}/directories/{directory}",
                Map.of("cat", catalog, "directory", id.name(), "ns", ns))
            .delete()) {
      assertThat(res.getStatus()).isEqualTo(NO_CONTENT.getStatusCode());
    }
  }

  public Directory getDirectory(String catalog, TableIdentifier id) {
    String ns =
        NamespaceUtils.joinNamespace(id.namespace(), NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    try (Response res =
        request(
                "polaris/v1/{cat}/namespaces/{ns}/directories/{directory}",
                Map.of("cat", catalog, "directory", id.name(), "ns", ns))
            .get()) {
      return res.readEntity(LoadDirectoryResponse.class).getDirectory();
    }
  }

  public Directory createDirectory(
      String catalog,
      TableIdentifier id,
      String baseLocation,
      DirectoryScannerConfig scannerConfig,
      Map<String, String> properties) {
    try (Response res = tryCreateDirectory(catalog, id, baseLocation, scannerConfig, properties)) {
      assertThat(res.getStatus())
          .describedAs(() -> res.readEntity(String.class))
          .isEqualTo(Response.Status.OK.getStatusCode());
      return res.readEntity(LoadDirectoryResponse.class).getDirectory();
    }
  }

  /** Same as {@link #createDirectory}, but returns the raw response, which the caller closes. */
  public Response tryCreateDirectory(String catalog, TableIdentifier id, String baseLocation) {
    return tryCreateDirectory(catalog, id, baseLocation, null, Map.of());
  }

  /** Same as {@link #createDirectory}, but returns the raw response, which the caller closes. */
  public Response tryCreateDirectory(
      String catalog,
      TableIdentifier id,
      String baseLocation,
      DirectoryScannerConfig scannerConfig,
      Map<String, String> properties) {
    String ns =
        NamespaceUtils.joinNamespace(id.namespace(), NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    return request(
            "polaris/v1/{cat}/namespaces/{ns}/directories/", Map.of("cat", catalog, "ns", ns))
        .post(
            Entity.json(
                CreateDirectoryRequest.builder()
                    .setName(id.name())
                    .setBaseLocation(baseLocation)
                    .setScannerConfig(scannerConfig)
                    .setProperties(properties)
                    .build()));
  }

  public Directory updateDirectory(
      String catalog, TableIdentifier id, UpdateDirectoryRequest updateRequest) {
    try (Response res = tryUpdateDirectory(catalog, id, updateRequest)) {
      assertThat(res.getStatus())
          .describedAs(() -> res.readEntity(String.class))
          .isEqualTo(Response.Status.OK.getStatusCode());
      return res.readEntity(LoadDirectoryResponse.class).getDirectory();
    }
  }

  /** Same as {@link #updateDirectory}, but returns the raw response, which the caller closes. */
  public Response tryUpdateDirectory(
      String catalog, TableIdentifier id, UpdateDirectoryRequest updateRequest) {
    String ns =
        NamespaceUtils.joinNamespace(id.namespace(), NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    return request(
            "polaris/v1/{cat}/namespaces/{ns}/directories/{directory}",
            Map.of("cat", catalog, "directory", id.name(), "ns", ns))
        .post(Entity.json(updateRequest));
  }

  /** Same as {@link #dropDirectory}, but returns the raw response, which the caller closes. */
  public Response tryDropDirectory(String catalog, TableIdentifier id) {
    String ns =
        NamespaceUtils.joinNamespace(id.namespace(), NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    return request(
            "polaris/v1/{cat}/namespaces/{ns}/directories/{directory}",
            Map.of("cat", catalog, "directory", id.name(), "ns", ns))
        .delete();
  }
}
