/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.dolphinscheduler.ai.connection;

import java.util.function.Function;

/**
 * The JDBC url of a Databricks connection for the Databricks JDBC driver, with the authentication in the url: the
 * personal access token (AuthMech=3) or the OAuth secret of a service principal (AuthMech=11).
 */
public final class DatabricksUrl {

    public static final String DRIVER = "com.databricks.client.jdbc.Driver";

    private DatabricksUrl() {
    }

    /**
     * @param secret the value written for a secret field, e.g. its {@code ${stconn...}} reference or its value
     */
    public static String of(SeatunnelConnection connection, Function<String, String> secret) {
        StringBuilder url = new StringBuilder("jdbc:databricks://").append(connection.param("host").trim())
                .append(":").append(connection.param("port")).append("/default;transportMode=http;ssl=1;httpPath=")
                .append(connection.param("http_path").trim()).append(";ConnCatalog=")
                .append(connection.param("catalog").trim());
        if (!connection.param("schema").isBlank()) {
            url.append(";ConnSchema=").append(connection.param("schema").trim());
        }
        if (connection.param("auth_type").equals("OAUTH_M2M")) {
            url.append(";AuthMech=11;Auth_Flow=1;OAuth2ClientId=").append(connection.param("client_id").trim())
                    .append(";OAuth2Secret=").append(secret.apply("client_secret"));
        } else {
            url.append(";AuthMech=3;UID=token;PWD=").append(secret.apply("token"));
        }
        String params = connection.param("jdbc_params").trim().replaceAll("^;+", "");
        if (!params.isEmpty()) {
            url.append(";").append(params);
        }
        return url.toString();
    }
}
