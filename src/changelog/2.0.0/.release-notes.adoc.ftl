////
    Licensed to the Apache Software Foundation (ASF) under one or more
    contributor license agreements.  See the NOTICE file distributed with
    this work for additional information regarding copyright ownership.
    The ASF licenses this file to You under the Apache License, Version 2.0
    (the "License"); you may not use this file except in compliance with
    the License.  You may obtain a copy of the License at

         https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
////

${"[#release-notes-" + release.version?replace("[^a-zA-Z0-9]", "-", "r") + "]"}
== ${release.version}

<#if release.date?has_content>Release date:: ${release.date}</#if>

This is the first release of Apache Flume RPC, which contains the components moved out of the main Flume repository in Flume 2.0.0:

* the Avro client, source and sink, and the Avro event serializer (`flume-avro-client`, `flume-avro-source`, `flume-avro-sink` and `flume-avro-serializer`),
* the Thrift client, source and sink (`flume-thrift-client`, `flume-thrift-source` and `flume-thrift-sink`),
* the spooling directory source (`flume-spooldir-source`),
* the embedded agent (`flume-embedded-agent`).

It requires Flume 2.0.0 or later.

<#include "../.changelog.adoc.ftl">
