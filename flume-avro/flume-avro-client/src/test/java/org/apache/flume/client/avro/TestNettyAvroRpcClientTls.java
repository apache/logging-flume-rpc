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

import static org.junit.Assert.assertThrows;

import io.netty.handler.ssl.SslHandler;
import java.io.File;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.Collection;
import java.util.Properties;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import org.apache.avro.ipc.Server;
import org.apache.avro.ipc.specific.SpecificResponder;
import org.apache.flume.api.FlumeClientException;
import org.apache.flume.api.RpcClientConfigurationConstants;
import org.apache.flume.avro.AvroSourceProtocol;
import org.apache.flume.client.avro.RpcTestUtils.OKAvroHandler;
import org.apache.flume.event.EventBuilder;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

/**
 * Checks that {@link NettyAvroRpcClient} verifies the identity of the server.
 */
@RunWith(Parameterized.class)
public class TestNettyAvroRpcClientTls {

    // RFC 6761 recommends that `*.localhost` resolves to the loopback interface.
    private static final String TARGET_HOSTNAME = "flume.localhost";
    private static final String OTHER_HOSTNAME = "other-flume.localhost";
    private static final String TARGET_IP = "127.0.0.1";
    private static final String OTHER_IP = "127.0.0.2";

    private static final KeyPair CA_KEY_PAIR = X509Certificates.generateKeyPair();
    private static final KeyPair SERVER_KEY_PAIR = X509Certificates.generateKeyPair();

    private static final X509Certificate CA_CERT;
    // Certificates with a CN only
    private static final X509Certificate TARGET_CN_CERT;
    private static final X509Certificate OTHER_CN_CERT;
    // Certificates with a DNS Subject Alternative Name
    private static final X509Certificate TARGET_DNS_CERT;
    private static final X509Certificate OTHER_DNS_CERT;
    // Certificates with an IP Subject Alternative Name
    private static final X509Certificate TARGET_IP_CERT;
    private static final X509Certificate OTHER_IP_CERT;

    static {
        try {
            CA_CERT = X509Certificates.generateCACertificate(CA_KEY_PAIR);
            TARGET_CN_CERT = serverCertificate("CN=" + TARGET_HOSTNAME, null, null);
            OTHER_CN_CERT = serverCertificate("CN=" + OTHER_HOSTNAME, null, null);
            TARGET_DNS_CERT = serverCertificate("CN=Test Server", TARGET_HOSTNAME, null);
            OTHER_DNS_CERT = serverCertificate("CN=Other Server", OTHER_HOSTNAME, null);
            TARGET_IP_CERT = serverCertificate("CN=Test Server", null, TARGET_IP);
            OTHER_IP_CERT = serverCertificate("CN=Other Server", null, OTHER_IP);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @ClassRule
    public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

    private static File trustStore;

    @Parameters(name = "{0} with {1}, trust-all-certs={2}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][] {
            // Matching certificates are accepted
            {TARGET_HOSTNAME, "TARGET_CN_CERT", false, true},
            {TARGET_HOSTNAME, "TARGET_DNS_CERT", false, true},
            {TARGET_IP, "TARGET_IP_CERT", false, true},
            // The other certificates are valid for the other host: they fail below only because of the name
            {OTHER_HOSTNAME, "OTHER_CN_CERT", false, true},
            {OTHER_HOSTNAME, "OTHER_DNS_CERT", false, true},
            // Certificates for another host are rejected
            {TARGET_HOSTNAME, "OTHER_CN_CERT", false, false},
            {TARGET_HOSTNAME, "OTHER_DNS_CERT", false, false},
            {TARGET_IP, "OTHER_IP_CERT", false, false},
            // Unless all certificates are trusted
            {TARGET_HOSTNAME, "OTHER_CN_CERT", true, true},
            {TARGET_HOSTNAME, "OTHER_DNS_CERT", true, true},
            {TARGET_IP, "OTHER_IP_CERT", true, true},
        });
    }

    private final String hostName;
    private final X509Certificate serverCertificate;
    private final boolean trustAllCerts;
    private final boolean connectionSucceeds;

    private Server server;

    public TestNettyAvroRpcClientTls(
            String hostName, String serverCertificate, boolean trustAllCerts, boolean connectionSucceeds) {
        this.hostName = hostName;
        this.serverCertificate = certificate(serverCertificate);
        this.trustAllCerts = trustAllCerts;
        this.connectionSucceeds = connectionSucceeds;
    }

    @BeforeClass
    public static void setUpClass() throws Exception {
        AvroClassTrust.install();
        // Name resolution of `*.localhost` varies across platforms: skip the tests if it does not work.
        Assume.assumeTrue(resolves(TARGET_HOSTNAME) && resolves(OTHER_HOSTNAME));
        trustStore = X509Certificates.store(
                X509Certificates.createTrustStore(CA_CERT), TEMP_FOLDER.newFile("truststore.p12"));
    }

    @Before
    public void setUp() throws Exception {
        SSLContext sslContext = serverSslContext(serverCertificate);
        server = RpcTestUtils.newNettyServer(
                new SpecificResponder(AvroSourceProtocol.class, new OKAvroHandler()),
                // Bind to all interfaces, to accept connections for every test host name
                new InetSocketAddress(0),
                ch -> {
                    SSLEngine engine = sslContext.createSSLEngine();
                    engine.setUseClientMode(false);
                    ch.pipeline().addLast("ssl", new SslHandler(engine));
                });
        server.start();
    }

    @After
    public void tearDown() {
        if (server != null) {
            RpcTestUtils.stopServer(server);
        }
    }

    @Test
    public void testServerIdentity() throws Exception {
        if (connectionSucceeds) {
            sendEvent();
        } else {
            assertThrows(FlumeClientException.class, this::sendEvent);
        }
    }

    private void sendEvent() throws Exception {
        Properties props = new Properties();
        props.setProperty(RpcClientConfigurationConstants.CONFIG_HOSTS, "h1");
        props.setProperty(
                RpcClientConfigurationConstants.CONFIG_HOSTS_PREFIX + "h1", hostName + ":" + server.getPort());
        props.setProperty(RpcClientConfigurationConstants.CONFIG_SSL, "true");
        props.setProperty(RpcClientConfigurationConstants.CONFIG_TRUST_ALL_CERTS, String.valueOf(trustAllCerts));
        props.setProperty(RpcClientConfigurationConstants.CONFIG_TRUSTSTORE, trustStore.getAbsolutePath());
        props.setProperty(RpcClientConfigurationConstants.CONFIG_TRUSTSTORE_TYPE, X509Certificates.STORE_TYPE);
        props.setProperty(RpcClientConfigurationConstants.CONFIG_TRUSTSTORE_PASSWORD, X509Certificates.STORE_PASSWORD);
        props.setProperty(RpcClientConfigurationConstants.CONFIG_REQUEST_TIMEOUT, "5000");
        NettyAvroRpcClient client = NettyAvroRpcClient.newInstance();
        try {
            client.configure(props);
            client.append(EventBuilder.withBody("Test message for host " + hostName, StandardCharsets.UTF_8));
        } finally {
            client.close();
        }
    }

    private static SSLContext serverSslContext(X509Certificate certificate) throws Exception {
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(
                X509Certificates.createKeyStore(SERVER_KEY_PAIR, certificate, CA_CERT),
                X509Certificates.STORE_PASSWORD.toCharArray());
        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(kmf.getKeyManagers(), null, null);
        return sslContext;
    }

    private static X509Certificate serverCertificate(String subjectDn, String dnsName, String ipAddress)
            throws Exception {
        return X509Certificates.generateServerCertificate(
                SERVER_KEY_PAIR, CA_KEY_PAIR.getPrivate(), subjectDn, dnsName, ipAddress);
    }

    private static X509Certificate certificate(String name) {
        switch (name) {
            case "TARGET_CN_CERT":
                return TARGET_CN_CERT;
            case "OTHER_CN_CERT":
                return OTHER_CN_CERT;
            case "TARGET_DNS_CERT":
                return TARGET_DNS_CERT;
            case "OTHER_DNS_CERT":
                return OTHER_DNS_CERT;
            case "TARGET_IP_CERT":
                return TARGET_IP_CERT;
            case "OTHER_IP_CERT":
                return OTHER_IP_CERT;
            default:
                throw new IllegalArgumentException(name);
        }
    }

    private static boolean resolves(String hostName) {
        try {
            InetAddress.getByName(hostName);
            return true;
        } catch (UnknownHostException e) {
            return false;
        }
    }
}
