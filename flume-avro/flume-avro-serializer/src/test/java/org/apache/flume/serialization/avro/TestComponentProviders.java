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
package org.apache.flume.serialization.avro;

import static org.junit.Assert.assertEquals;

import java.util.HashMap;
import java.util.Map;
import java.util.ServiceLoader;
import org.apache.flume.spi.EventDeserializerProvider;
import org.apache.flume.spi.EventSerializerProvider;
import org.junit.Test;

public class TestComponentProviders {

    @Test
    public void registersAvroEventDeserializerProvider() {
        Map<String, Class<?>> providers = new HashMap<>();
        for (EventDeserializerProvider provider : ServiceLoader.load(EventDeserializerProvider.class)) {
            providers.put(provider.getName(), provider.getComponentClass());
        }
        assertEquals(AvroEventDeserializer.Builder.class, providers.get("avro"));
    }

    @Test
    public void registersFlumeEventAvroEventSerializerProvider() {
        Map<String, Class<?>> providers = new HashMap<>();
        for (EventSerializerProvider provider : ServiceLoader.load(EventSerializerProvider.class)) {
            providers.put(provider.getName(), provider.getComponentClass());
        }
        assertEquals(FlumeEventAvroEventSerializer.Builder.class, providers.get("avro_event"));
    }
}
