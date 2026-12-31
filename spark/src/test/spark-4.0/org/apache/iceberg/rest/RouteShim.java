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

import org.apache.iceberg.rest.HTTPRequest.HTTPMethod;
import org.apache.iceberg.rest.RESTCatalogAdapter.Route;
import org.apache.iceberg.util.Pair;

/** Iceberg 1.10 nests the test Route enum in RESTCatalogAdapter. */
final class RouteShim {
  private final Route route;

  private RouteShim(Route route) {
    this.route = route;
  }

  /** Returns the matching route, or null when no route matches. */
  static RouteShim from(HTTPMethod method, String path) {
    Pair<Route, Map<String, String>> match = Route.from(method, path);
    return match == null ? null : new RouteShim(match.first());
  }

  Class<? extends RESTRequest> requestClass() {
    return route.requestClass();
  }

  Class<? extends RESTResponse> responseClass() {
    return route.responseClass();
  }

  boolean isTokens() {
    return route == Route.TOKENS;
  }
}
