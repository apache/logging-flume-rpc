/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.flume.client.avro;

import org.apache.avro.ipc.HandshakeMatch;
import org.apache.avro.ipc.HandshakeRequest;
import org.apache.avro.ipc.HandshakeResponse;
import org.apache.avro.ipc.MD5;
import org.apache.avro.util.ClassSecurityValidator;
import org.apache.flume.avro.AvroFlumeEvent;
import org.apache.flume.avro.AvroSourceProtocol;
import org.apache.flume.avro.Status;

/**
 * Adds the classes Flume exchanges over Avro RPC to Avro's class allow-list.
 * <p>
 * Since 1.12.2 Avro refuses to resolve any class from a schema name unless
 * {@link ClassSecurityValidator} trusts it, and by default it trusts neither its
 * own IPC handshake records nor Flume's generated protocol classes. This keeps
 * whatever the global predicate already trusts (including the
 * {@code org.apache.avro.SERIALIZABLE_*} system properties) and adds those
 * classes to it.
 * </p>
 */
public final class AvroClassTrust {

    private static boolean installed;

    private AvroClassTrust() {}

    /**
     * Makes Avro trust the classes Flume's Avro RPC uses. Safe to call more than once.
     */
    public static synchronized void install() {
        if (installed) {
            return;
        }
        ClassSecurityValidator.ClassSecurityPredicate flumeClasses = ClassSecurityValidator.builder()
                .add(HandshakeRequest.class)
                .add(HandshakeResponse.class)
                .add(HandshakeMatch.class)
                .add(MD5.class)
                .add(AvroFlumeEvent.class)
                .add(AvroSourceProtocol.class)
                .add(Status.class)
                .build();
        ClassSecurityValidator.setGlobal(
                ClassSecurityValidator.composite(ClassSecurityValidator.getGlobal(), flumeClasses));
        installed = true;
    }
}
