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

import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URI;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.io.CharStreams;
import org.apache.iceberg.rest.HTTPRequest.HTTPMethod;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.util.Pair;

import static java.lang.String.format;

import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

/**
 * Serves Iceberg's test {@link RESTCatalogAdapter} over HTTP. Modified version of Iceberg's
 * org/apache/iceberg/rest/RESTCatalogServlet.java, which cannot be used here because it links
 * against the unshaded Jackson and HttpClient that iceberg-spark-runtime relocates.
 */
public class RESTCatalogServlet extends HttpServlet {
  private static final Logger LOG = LoggerFactory.getLogger(RESTCatalogServlet.class);
  private static final URI BASE_URI = URI.create("http://localhost");

  private final RESTCatalogAdapter restCatalogAdapter;
  private final Map<String, String> responseHeaders =
      ImmutableMap.of("Content-Type", "application/json");

  public RESTCatalogServlet(RESTCatalogAdapter restCatalogAdapter) {
    this.restCatalogAdapter = restCatalogAdapter;
  }

  @Override
  protected void doGet(HttpServletRequest request, HttpServletResponse response)
      throws IOException {
    execute(ServletRequestContext.from(request), response);
  }

  @Override
  protected void doHead(HttpServletRequest request, HttpServletResponse response)
      throws IOException {
    execute(ServletRequestContext.from(request), response);
  }

  @Override
  protected void doPost(HttpServletRequest request, HttpServletResponse response)
      throws IOException {
    execute(ServletRequestContext.from(request), response);
  }

  @Override
  protected void doDelete(HttpServletRequest request, HttpServletResponse response)
      throws IOException {
    execute(ServletRequestContext.from(request), response);
  }

  protected void execute(ServletRequestContext context, HttpServletResponse response)
      throws IOException {
    response.setStatus(HttpServletResponse.SC_OK);
    responseHeaders.forEach(response::setHeader);

    if (context.error().isPresent()) {
      response.setStatus(HttpServletResponse.SC_BAD_REQUEST);
      RESTObjectMapper.mapper().writeValue(response.getWriter(), context.error().get());
      return;
    }

    try {
      HTTPRequest request =
          ImmutableHTTPRequest.builder()
              .baseUri(BASE_URI)
              .method(context.method())
              .path(context.path())
              .queryParameters(context.queryParams())
              .headers(HTTPHeaders.of(context.headers()))
              .body(context.body())
              .build();
      Object responseBody =
          restCatalogAdapter.execute(request, context.responseClass(), handle(response), h -> {});

      if (responseBody != null) {
        RESTObjectMapper.mapper().writeValue(response.getWriter(), responseBody);
      }
    } catch (RESTException e) {
      LOG.error("Error processing REST request", e);
      response.setStatus(HttpServletResponse.SC_INTERNAL_SERVER_ERROR);
    } catch (Exception e) {
      LOG.error("Unexpected exception when processing REST request", e);
      response.setStatus(HttpServletResponse.SC_INTERNAL_SERVER_ERROR);
    }
  }

  protected Consumer<ErrorResponse> handle(HttpServletResponse response) {
    return (errorResponse) -> {
      response.setStatus(errorResponse.code());
      try {
        RESTObjectMapper.mapper().writeValue(response.getWriter(), errorResponse);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    };
  }

  public static class ServletRequestContext {
    private HTTPMethod method;
    private Class<? extends RESTResponse> responseClass;
    private String path;
    private Map<String, String> headers;
    private Map<String, String> queryParams;
    private Object body;

    private ErrorResponse errorResponse;

    private ServletRequestContext(ErrorResponse errorResponse) {
      this.errorResponse = errorResponse;
    }

    private ServletRequestContext(
        HTTPMethod method,
        Class<? extends RESTResponse> responseClass,
        String path,
        Map<String, String> headers,
        Map<String, String> queryParams,
        Object body) {
      this.method = method;
      this.responseClass = responseClass;
      this.path = path;
      this.headers = headers;
      this.queryParams = queryParams;
      this.body = body;
    }

    static ServletRequestContext from(HttpServletRequest request) throws IOException {
      HTTPMethod method = HTTPMethod.valueOf(request.getMethod());
      String path = request.getRequestURI().substring(1);
      Object route = Routes.from(method, path);

      if (route == null) {
        return new ServletRequestContext(
            ErrorResponse.builder()
                .responseCode(400)
                .withType("BadRequestException")
                .withMessage(format("No route for request: %s %s", method, path))
                .build());
      }

      Class<? extends RESTRequest> requestClass = Routes.requestClass(route);
      Object requestBody = null;
      if (requestClass != null) {
        requestBody = RESTObjectMapper.mapper().readValue(request.getReader(), requestClass);
      } else if (Routes.isTokens(route)) {
        try (Reader reader = new InputStreamReader(request.getInputStream())) {
          requestBody = RESTUtil.decodeFormData(CharStreams.toString(reader));
        }
      }

      Map<String, String> queryParams =
          request.getParameterMap().entrySet().stream()
              .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue()[0]));
      Map<String, String> headers =
          Collections.list(request.getHeaderNames()).stream()
              .collect(Collectors.toMap(Function.identity(), request::getHeader));

      return new ServletRequestContext(
          method, Routes.responseClass(route), path, headers, queryParams, requestBody);
    }

    public HTTPMethod method() {
      return method;
    }

    public Class<? extends RESTResponse> responseClass() {
      return responseClass;
    }

    public String path() {
      return path;
    }

    public Map<String, String> headers() {
      return headers;
    }

    public Map<String, String> queryParams() {
      return queryParams;
    }

    public Object body() {
      return body;
    }

    public Optional<ErrorResponse> error() {
      return Optional.ofNullable(errorResponse);
    }
  }

  /**
   * Reflective access to Iceberg's test {@code Route} enum. Iceberg 1.11 moved it from a nested
   * enum of {@link RESTCatalogAdapter} to a top-level class, and the Spark 4.x profiles test
   * against Iceberg versions on both sides of that move.
   */
  private static final class Routes {
    private static final Class<?> ROUTE = routeClass();
    private static final Method FROM = method("from", HTTPMethod.class, String.class);
    private static final Method REQUEST_CLASS = method("requestClass");
    private static final Method RESPONSE_CLASS = method("responseClass");

    private static Class<?> routeClass() {
      try {
        return Class.forName("org.apache.iceberg.rest.Route");
      } catch (ClassNotFoundException e) {
        try {
          return Class.forName("org.apache.iceberg.rest.RESTCatalogAdapter$Route");
        } catch (ClassNotFoundException nested) {
          nested.addSuppressed(e);
          throw new IllegalStateException("Cannot find Iceberg's test Route enum", nested);
        }
      }
    }

    private static Method method(String name, Class<?>... parameterTypes) {
      try {
        return ROUTE.getMethod(name, parameterTypes);
      } catch (NoSuchMethodException e) {
        throw new IllegalStateException("Cannot find " + ROUTE.getName() + "." + name, e);
      }
    }

    private static Object invoke(Method method, Object target, Object... args) {
      try {
        return method.invoke(target, args);
      } catch (IllegalAccessException e) {
        throw new IllegalStateException("Cannot call " + method, e);
      } catch (InvocationTargetException e) {
        throw new IllegalStateException("Failed calling " + method, e.getCause());
      }
    }

    /** Returns the matching route, or null when no route matches. */
    static Object from(HTTPMethod method, String path) {
      Pair<?, ?> routeAndVars = (Pair<?, ?>) invoke(FROM, null, method, path);
      return routeAndVars == null ? null : routeAndVars.first();
    }

    @SuppressWarnings("unchecked")
    static Class<? extends RESTRequest> requestClass(Object route) {
      return (Class<? extends RESTRequest>) invoke(REQUEST_CLASS, route);
    }

    @SuppressWarnings("unchecked")
    static Class<? extends RESTResponse> responseClass(Object route) {
      return (Class<? extends RESTResponse>) invoke(RESPONSE_CLASS, route);
    }

    static boolean isTokens(Object route) {
      return "TOKENS".equals(((Enum<?>) route).name());
    }
  }
}
