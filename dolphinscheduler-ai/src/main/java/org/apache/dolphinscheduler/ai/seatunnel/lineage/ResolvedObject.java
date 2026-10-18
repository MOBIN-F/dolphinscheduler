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

package org.apache.dolphinscheduler.ai.seatunnel.lineage;

/**
 * An object a source reads once the regular expressions are expanded.
 *
 * @param table    null when the object is not known, e.g. a regular expression which could not be expanded
 * @param routable see {@link DeclaredObject#routable()}
 * @param stale    see {@link Relation#stale()}
 */
public record ResolvedObject(TableId table, String rule, LineageMode mode, boolean routable, boolean stale) {

    /**
     * The object of a declaration which needs no expansion.
     */
    public static ResolvedObject of(DeclaredObject declared) {
        return new ResolvedObject(declared.table(), declared.rule(), declared.mode(), declared.routable(), false);
    }
}
