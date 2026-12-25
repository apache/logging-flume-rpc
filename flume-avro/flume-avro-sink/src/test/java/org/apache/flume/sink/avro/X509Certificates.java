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
package org.apache.flume.sink.avro;

import java.io.File;
import java.io.FileOutputStream;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.InetAddress;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.BasicConstraints;
import org.bouncycastle.asn1.x509.ExtendedKeyUsage;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.asn1.x509.KeyPurposeId;
import org.bouncycastle.asn1.x509.KeyUsage;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.ContentSigner;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;

/**
 * Generates X.509 certificates and key stores for TLS tests.
 */
final class X509Certificates {

    static final String STORE_TYPE = "PKCS12";
    static final String STORE_PASSWORD = "aStoreSecret";

    private static final String CA_DN = "CN=Test CA";
    private static final long MINUTE_IN_MILLIS = 60_000L;
    private static final long DAY_IN_MILLIS = 24 * 60 * MINUTE_IN_MILLIS;
    private static final SecureRandom RANDOM = new SecureRandom();

    static KeyPair generateKeyPair() {
        try {
            KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
            generator.initialize(2048);
            return generator.generateKeyPair();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    static X509Certificate generateCACertificate(KeyPair keyPair) throws Exception {
        JcaX509v3CertificateBuilder builder = getCertificateBuilder(keyPair.getPublic(), CA_DN, true);
        builder.addExtension(Extension.keyUsage, true, new KeyUsage(KeyUsage.keyCertSign));
        return buildCertificate(builder, keyPair.getPrivate());
    }

    /**
     * Creates a server certificate signed by the test CA.
     *
     * @param keyPair the subject key pair
     * @param caKey the private key of the CA
     * @param subjectDn the subject distinguished name, for example {@code CN=example.com}
     * @param dnsName a DNS Subject Alternative Name, or {@code null} to omit it
     * @param ipAddress an IP address Subject Alternative Name, or {@code null} to omit it
     */
    static X509Certificate generateServerCertificate(
            KeyPair keyPair, PrivateKey caKey, String subjectDn, String dnsName, String ipAddress) throws Exception {
        JcaX509v3CertificateBuilder builder = getCertificateBuilder(keyPair.getPublic(), subjectDn, false);
        builder.addExtension(
                Extension.keyUsage, true, new KeyUsage(KeyUsage.digitalSignature | KeyUsage.keyEncipherment));
        builder.addExtension(Extension.extendedKeyUsage, false, new ExtendedKeyUsage(KeyPurposeId.id_kp_serverAuth));
        List<GeneralName> names = new ArrayList<>();
        if (dnsName != null) {
            names.add(new GeneralName(GeneralName.dNSName, dnsName));
        }
        if (ipAddress != null) {
            names.add(new GeneralName(GeneralName.iPAddress, ipAddress));
        }
        if (!names.isEmpty()) {
            builder.addExtension(
                    Extension.subjectAlternativeName, false, new GeneralNames(names.toArray(new GeneralName[0])));
        }
        return buildCertificate(builder, caKey);
    }

    /**
     * Writes a key store for a {@code localhost} server and a trust store with its CA.
     *
     * <p>The server certificate names {@code localhost} and the loopback address.</p>
     *
     * @param keyStoreFile the key store to create
     * @param keyStoreType the type of the key store, for example {@code PKCS12}
     * @param trustStoreFile the trust store to create
     * @param trustStoreType the type of the trust store, for example {@code JKS}
     * @param password the password of both stores and of the private key
     */
    static void createLocalhostStores(
            File keyStoreFile, String keyStoreType, File trustStoreFile, String trustStoreType, String password)
            throws Exception {
        KeyPair caKeyPair = generateKeyPair();
        KeyPair serverKeyPair = generateKeyPair();
        X509Certificate caCert = generateCACertificate(caKeyPair);
        X509Certificate serverCert = generateServerCertificate(
                serverKeyPair,
                caKeyPair.getPrivate(),
                "CN=localhost",
                "localhost",
                InetAddress.getLoopbackAddress().getHostAddress());
        store(createKeyStore(keyStoreType, password, serverKeyPair, serverCert, caCert), password, keyStoreFile);
        store(createTrustStore(trustStoreType, caCert), password, trustStoreFile);
    }

    /**
     * Creates a key store of type {@link #STORE_TYPE} with a single private key entry.
     */
    static KeyStore createKeyStore(KeyPair keyPair, X509Certificate... chain) throws Exception {
        return createKeyStore(STORE_TYPE, STORE_PASSWORD, keyPair, chain);
    }

    /**
     * Creates a key store with a single private key entry.
     */
    static KeyStore createKeyStore(String type, String password, KeyPair keyPair, X509Certificate... chain)
            throws Exception {
        KeyStore keyStore = KeyStore.getInstance(type);
        keyStore.load(null, null);
        keyStore.setKeyEntry("key", keyPair.getPrivate(), password.toCharArray(), (Certificate[]) chain);
        return keyStore;
    }

    /**
     * Creates a trust store of type {@link #STORE_TYPE} with a single trusted certificate.
     */
    static KeyStore createTrustStore(X509Certificate certificate) throws Exception {
        return createTrustStore(STORE_TYPE, certificate);
    }

    /**
     * Creates a trust store with a single trusted certificate.
     */
    static KeyStore createTrustStore(String type, X509Certificate certificate) throws Exception {
        KeyStore trustStore = KeyStore.getInstance(type);
        trustStore.load(null, null);
        trustStore.setCertificateEntry("ca", certificate);
        return trustStore;
    }

    /**
     * Writes a store protected by {@link #STORE_PASSWORD}.
     */
    static File store(KeyStore keyStore, File file) throws Exception {
        return store(keyStore, STORE_PASSWORD, file);
    }

    static File store(KeyStore keyStore, String password, File file) throws Exception {
        try (OutputStream out = new FileOutputStream(file)) {
            keyStore.store(out, password.toCharArray());
        }
        return file;
    }

    private static JcaX509v3CertificateBuilder getCertificateBuilder(
            PublicKey subjectKey, String subjectDn, boolean isCa) throws Exception {
        long now = System.currentTimeMillis();
        JcaX509v3CertificateBuilder builder = new JcaX509v3CertificateBuilder(
                new X500Name(CA_DN),
                new BigInteger(64, RANDOM),
                new Date(now - MINUTE_IN_MILLIS),
                new Date(now + DAY_IN_MILLIS),
                new X500Name(subjectDn),
                subjectKey);
        builder.addExtension(Extension.basicConstraints, true, new BasicConstraints(isCa));
        return builder;
    }

    private static X509Certificate buildCertificate(JcaX509v3CertificateBuilder builder, PrivateKey signerKey)
            throws Exception {
        ContentSigner signer = new JcaContentSignerBuilder("SHA256withRSA").build(signerKey);
        return new JcaX509CertificateConverter().getCertificate(builder.build(signer));
    }

    private X509Certificates() {}
}
