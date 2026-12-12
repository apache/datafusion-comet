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

package org.apache.iceberg.rest;

import java.util.Map;
import java.util.function.Consumer;

import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;

/**
 * Iceberg's test {@link RESTCatalogAdapter} that simulates REST catalog credential vending by
 * adding the given properties to the config of every {@link LoadTableResponse} (create, load,
 * update, register).
 *
 * <p>Overrides the four-argument {@code execute}, the one entry point whose signature is the same
 * in every Iceberg version Comet tests against. {@code handleRequest} changed in Iceberg 1.11.
 */
public class VendedCredentialsRESTCatalogAdapter extends RESTCatalogAdapter {
  private final Map<String, String> vendedCredentials;

  public VendedCredentialsRESTCatalogAdapter(
      Catalog catalog, Map<String, String> vendedCredentials) {
    super(catalog);
    this.vendedCredentials = ImmutableMap.copyOf(vendedCredentials);
  }

  @Override
  protected <T extends RESTResponse> T execute(
      HTTPRequest request,
      Class<T> responseType,
      Consumer<ErrorResponse> errorHandler,
      Consumer<Map<String, String>> responseHeaders) {
    T response = super.execute(request, responseType, errorHandler, responseHeaders);
    if (vendedCredentials.isEmpty() || !(response instanceof LoadTableResponse)) {
      return response;
    }

    LoadTableResponse original = (LoadTableResponse) response;
    return responseType.cast(
        LoadTableResponse.builder()
            .withTableMetadata(original.tableMetadata())
            .addAllConfig(original.config())
            .addAllConfig(vendedCredentials)
            .addAllCredentials(original.credentials())
            .build());
  }
}
