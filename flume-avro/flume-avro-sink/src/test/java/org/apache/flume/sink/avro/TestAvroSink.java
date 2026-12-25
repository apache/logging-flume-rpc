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

import com.google.common.base.Charsets;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.ssl.SslHandler;
import io.netty.util.concurrent.Future;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.Charset;
import java.security.KeyStore;
import java.security.Security;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import org.apache.avro.ipc.Responder;
import org.apache.avro.ipc.Server;
import org.apache.avro.ipc.netty.NettyServer;
import org.apache.avro.ipc.specific.SpecificResponder;
import org.apache.flume.Channel;
import org.apache.flume.ChannelSelector;
import org.apache.flume.Context;
import org.apache.flume.EventDeliveryException;
import org.apache.flume.Sink;
import org.apache.flume.Transaction;
import org.apache.flume.api.RpcClient;
import org.apache.flume.avro.AvroFlumeEvent;
import org.apache.flume.avro.AvroSourceProtocol;
import org.apache.flume.avro.Status;
import org.apache.flume.channel.BasicTransactionSemantics;
import org.apache.flume.channel.ChannelProcessor;
import org.apache.flume.channel.MemoryChannel;
import org.apache.flume.channel.ReplicatingChannelSelector;
import org.apache.flume.client.avro.AvroClassTrust;
import org.apache.flume.conf.Configurables;
import org.apache.flume.core.test.Whitebox;
import org.apache.flume.event.Event;
import org.apache.flume.event.EventBuilder;
import org.apache.flume.exception.ChannelException;
import org.apache.flume.instrumentation.SinkCounter;
import org.apache.flume.lifecycle.LifecycleController;
import org.apache.flume.lifecycle.LifecycleState;
import org.apache.flume.source.avro.AvroSource;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TestAvroSink {

    private static final Logger logger = LoggerFactory.getLogger(TestAvroSink.class);

    static {
        AvroClassTrust.install();
    }

    // Matches the name in the test server certificate
    private static final String hostname = "localhost";
    private static final Integer port;

    static {
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        } catch (IOException e) {
            throw new AssertionError("Cannot find free port", e);
        }
    }

    // Generated stores for a `localhost` server
    @ClassRule
    public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

    private static String keyStore;
    private static String trustStore;

    @BeforeClass
    public static void createStores() throws Exception {
        File keyStoreFile = TEMP_FOLDER.newFile("server.p12");
        File trustStoreFile = TEMP_FOLDER.newFile("truststore.jks");
        X509Certificates.createLocalhostStores(keyStoreFile, "PKCS12", trustStoreFile, "JKS", "password");
        keyStore = keyStoreFile.getAbsolutePath();
        trustStore = trustStoreFile.getAbsolutePath();
    }

    private AvroSink sink;
    private Channel channel;

    public void setUpSink() {
        setUpSink("none", 0);
    }

    public void setUpSink(String compressionType, int compressionLevel) {
        if (sink != null) {
            throw new RuntimeException("double setup");
        }
        sink = new AvroSink();
        channel = new MemoryChannel();

        Context context = createBaseContext();

        if (compressionType.equals("deflate")) {
            context.put("compression-type", compressionType);
            context.put("compression-level", Integer.toString(compressionLevel));
        }

        sink.setChannel(channel);

        Configurables.configure(sink, context);
        Configurables.configure(channel, context);
    }

    private Context createBaseContext() {
        Context context = new Context();

        context.put("hostname", hostname);
        context.put("port", String.valueOf(port));
        context.put("batch-size", String.valueOf(2));
        context.put("connect-timeout", String.valueOf(2000L));
        context.put("request-timeout", String.valueOf(3000L));

        return context;
    }

    /**
     * Creates a server whose event loops shut down without a quiet period.
     *
     * <p>{@link NettyServer#close()} shuts its event loops down one after the other,
     * each waiting for Netty's default quiet period of 2 s, which test servers do not need.
     */
    private static NettyServer newNettyServer(
            Responder responder, InetSocketAddress address, Consumer<SocketChannel> channelInitializer)
            throws InterruptedException {
        return new NettyServer(
                responder,
                address,
                channelInitializer,
                bootstrap -> {},
                new QuickShutdownEventLoopGroup(1),
                new QuickShutdownEventLoopGroup(10),
                null);
    }

    private static final class QuickShutdownEventLoopGroup extends MultiThreadIoEventLoopGroup {

        QuickShutdownEventLoopGroup(int nThreads) {
            super(nThreads, NioIoHandler.newFactory());
        }

        @Override
        public Future<?> shutdownGracefully() {
            return shutdownGracefully(0, 15, TimeUnit.SECONDS);
        }
    }

    private Server createServer(AvroSourceProtocol protocol) throws InterruptedException {

        Server server = newNettyServer(
                new SpecificResponder(AvroSourceProtocol.class, protocol),
                new InetSocketAddress(hostname, port),
                (ch) -> {});

        return server;
    }

    @Test
    public void testLifecycle() throws InterruptedException, InstantiationException, IllegalAccessException {
        setUpSink();
        Server server = createServer(new MockAvroServer());

        server.start();

        sink.start();
        Assert.assertTrue(LifecycleController.waitForOneOf(sink, LifecycleState.START_OR_ERROR, 5000));

        sink.stop();
        Assert.assertTrue(LifecycleController.waitForOneOf(sink, LifecycleState.STOP_OR_ERROR, 5000));

        server.close();
    }

    @Test
    public void testProcess()
            throws InterruptedException, EventDeliveryException, InstantiationException, IllegalAccessException {
        setUpSink();

        Event event = EventBuilder.withBody("test event 1", Charsets.UTF_8);
        Server server = createServer(new MockAvroServer());

        server.start();

        sink.start();
        Assert.assertTrue(LifecycleController.waitForOneOf(sink, LifecycleState.START_OR_ERROR, 5000));

        Transaction transaction = channel.getTransaction();

        transaction.begin();
        for (int i = 0; i < 10; i++) {
            channel.put(event);
        }
        transaction.commit();
        transaction.close();

        for (int i = 0; i < 5; i++) {
            Sink.Status status = sink.process();
            Assert.assertEquals(Sink.Status.READY, status);
        }

        Assert.assertEquals(Sink.Status.BACKOFF, sink.process());

        sink.stop();
        Assert.assertTrue(LifecycleController.waitForOneOf(sink, LifecycleState.STOP_OR_ERROR, 5000));

        server.close();
    }

    @Test
    public void testChannelException()
            throws InterruptedException, EventDeliveryException, InstantiationException, IllegalAccessException {
        setUpSink();

        Server server = createServer(new MockAvroServer());
        server.start();
        sink.start();
        Channel channel = Mockito.mock(Channel.class);
        Mockito.when(channel.take()).thenThrow(new ChannelException("dummy"));
        Transaction transaction = Mockito.mock(BasicTransactionSemantics.class);
        Mockito.when(channel.getTransaction()).thenReturn(transaction);
        sink.setChannel(channel);

        Sink.Status status = sink.process();

        sink.stop();
        server.close();

        SinkCounter sinkCounter = (SinkCounter) Whitebox.getInternalState(sink, "sinkCounter");
        Assert.assertEquals(1, sinkCounter.getChannelReadFail());
    }

    @Test
    public void testTimeout()
            throws InterruptedException, EventDeliveryException, InstantiationException, IllegalAccessException {
        setUpSink();
        Event event = EventBuilder.withBody("foo", Charsets.UTF_8);
        AtomicLong delay = new AtomicLong();
        Server server = createServer(new DelayMockAvroServer(delay));
        server.start();
        sink.start();
        Assert.assertTrue(LifecycleController.waitForOneOf(sink, LifecycleState.START_OR_ERROR, 5000));

        Transaction txn = channel.getTransaction();
        txn.begin();
        for (int i = 0; i < 4; i++) {
            channel.put(event);
        }
        txn.commit();
        txn.close();

        // should throw EventDeliveryException due to connect timeout
        delay.set(3000L); // because connect-timeout = 2000
        boolean threw = false;
        try {
            sink.process();
        } catch (EventDeliveryException ex) {
            logger.info("Correctly threw due to connect timeout. Exception follows.", ex);
            threw = true;
        }

        Assert.assertTrue("Must throw due to connect timeout", threw);

        // now, allow the connect handshake to occur
        delay.set(0);
        sink.process();

        // should throw another EventDeliveryException due to request timeout
        delay.set(4000L); // because request-timeout = 3000
        threw = false;
        try {
            sink.process();
        } catch (EventDeliveryException ex) {
            logger.info("Correctly threw due to request timeout. Exception follows.", ex);
            threw = true;
        }

        Assert.assertTrue("Must throw due to request timeout", threw);

        sink.stop();
        Assert.assertTrue(LifecycleController.waitForOneOf(sink, LifecycleState.STOP_OR_ERROR, 5000));
        server.close();

        SinkCounter sinkCounter = (SinkCounter) Whitebox.getInternalState(sink, "sinkCounter");
        Assert.assertEquals(2, sinkCounter.getEventWriteFail());
    }

    @Test
    public void testFailedConnect()
            throws InterruptedException, EventDeliveryException, InstantiationException, IllegalAccessException {

        setUpSink();
        Event event = EventBuilder.withBody("test event 1", Charset.forName("UTF8"));
        Server server = createServer(new MockAvroServer());

        server.start();
        sink.start();
        Assert.assertTrue(LifecycleController.waitForOneOf(sink, LifecycleState.START_OR_ERROR, 5000));

        Thread.sleep(500L); // let socket startup
        server.close();
        Thread.sleep(500L); // sleep a little to allow close occur

        Transaction transaction = channel.getTransaction();

        transaction.begin();
        for (int i = 0; i < 10; i++) {
            channel.put(event);
        }
        transaction.commit();
        transaction.close();

        for (int i = 0; i < 5; i++) {
            boolean threwException = false;
            try {
                sink.process();
            } catch (EventDeliveryException e) {
                threwException = true;
            }
            Assert.assertTrue("Must throw EventDeliveryException if disconnected", threwException);
        }

        server = createServer(new MockAvroServer());
        server.start();

        for (int i = 0; i < 5; i++) {
            Sink.Status status = sink.process();
            Assert.assertEquals(Sink.Status.READY, status);
        }

        Assert.assertEquals(Sink.Status.BACKOFF, sink.process());

        sink.stop();
        Assert.assertTrue(LifecycleController.waitForOneOf(sink, LifecycleState.STOP_OR_ERROR, 5000));
        server.close();

        SinkCounter sinkCounter = (SinkCounter) Whitebox.getInternalState(sink, "sinkCounter");
        Assert.assertEquals(5, sinkCounter.getEventWriteFail());
        Assert.assertEquals(4, sinkCounter.getConnectionFailedCount());
    }

    @Test
    public void testReset() throws Exception {

        setUpSink();
        Server server = createServer(new MockAvroServer());

        server.start();

        Context context = new Context();

        context.put("hostname", hostname);
        context.put("port", String.valueOf(port));
        context.put("batch-size", String.valueOf(2));
        context.put("connect-timeout", String.valueOf(2000L));
        context.put("request-timeout", String.valueOf(3000L));
        context.put("reset-connection-interval", String.valueOf("5"));

        sink.setChannel(channel);
        Configurables.configure(sink, context);
        sink.start();
        RpcClient firstClient = sink.getUnderlyingClient();
        Thread.sleep(6000);
        Transaction t = channel.getTransaction();
        t.begin();
        channel.put(EventBuilder.withBody("This is a test", Charset.defaultCharset()));
        t.commit();
        t.close();
        sink.process();
        // Make sure they are not the same object, connection should be reset
        Assert.assertFalse(firstClient == sink.getUnderlyingClient());
        sink.stop();

        context.put("hostname", hostname);
        context.put("port", String.valueOf(port));
        context.put("batch-size", String.valueOf(2));
        context.put("connect-timeout", String.valueOf(2000L));
        context.put("request-timeout", String.valueOf(3000L));
        context.put("reset-connection-interval", String.valueOf("0"));

        sink.setChannel(channel);
        Configurables.configure(sink, context);
        sink.start();
        firstClient = sink.getUnderlyingClient();
        Thread.sleep(6000);
        // Make sure they are the same object, since connection should not be reset
        Assert.assertTrue(firstClient == sink.getUnderlyingClient());
        sink.stop();

        context.clear();
        context.put("hostname", hostname);
        context.put("port", String.valueOf(port));
        context.put("batch-size", String.valueOf(2));
        context.put("connect-timeout", String.valueOf(2000L));
        context.put("request-timeout", String.valueOf(3000L));

        sink.setChannel(channel);
        Configurables.configure(sink, context);
        sink.start();
        firstClient = sink.getUnderlyingClient();
        Thread.sleep(6000);
        // Make sure they are the same object, since connection should not be reset
        Assert.assertTrue(firstClient == sink.getUnderlyingClient());
        sink.stop();
        server.close();
    }

    @Test
    public void testSslProcessTrustAllCerts()
            throws InterruptedException, EventDeliveryException, InstantiationException, IllegalAccessException {
        setUpSink();

        Context context = createBaseContext();
        context.put("ssl", String.valueOf(true));
        context.put("trust-all-certs", String.valueOf(true));

        Configurables.configure(sink, context);

        doTestSslProcess();
    }

    @Test
    public void testSslProcessWithComponentTruststore()
            throws InterruptedException, EventDeliveryException, InstantiationException, IllegalAccessException {
        setUpSink();

        Context context = createBaseContext();
        context.put("ssl", String.valueOf(true));
        context.put("truststore", trustStore);
        context.put("truststore-password", "password");

        Configurables.configure(sink, context);

        doTestSslProcess();
    }

    @Test
    public void testSslProcessWithComponentTruststoreNoPassword()
            throws InterruptedException, EventDeliveryException, InstantiationException, IllegalAccessException {
        setUpSink();

        Context context = createBaseContext();
        context.put("ssl", String.valueOf(true));
        context.put("truststore", trustStore);

        Configurables.configure(sink, context);

        doTestSslProcess();
    }

    @Test
    public void testSslProcessWithGlobalTruststore()
            throws InterruptedException, EventDeliveryException, InstantiationException, IllegalAccessException {
        setUpSink();

        System.setProperty("javax.net.ssl.trustStore", trustStore);
        System.setProperty("javax.net.ssl.trustStorePassword", "password");

        Context context = createBaseContext();
        context.put("ssl", String.valueOf(true));

        Configurables.configure(sink, context);

        doTestSslProcess();

        System.clearProperty("javax.net.ssl.trustStore");
        System.clearProperty("javax.net.ssl.trustStorePassword");
    }

    @Test
    public void testSslProcessWithGlobalTruststoreNoPassword()
            throws InterruptedException, EventDeliveryException, InstantiationException, IllegalAccessException {
        setUpSink();

        System.setProperty("javax.net.ssl.trustStore", trustStore);

        Context context = createBaseContext();
        context.put("ssl", String.valueOf(true));

        Configurables.configure(sink, context);

        doTestSslProcess();

        System.clearProperty("javax.net.ssl.trustStore");
    }

    private void doTestSslProcess()
            throws InterruptedException, EventDeliveryException, InstantiationException, IllegalAccessException {
        Server server = createSslServer(new MockAvroServer());
        server.start();

        sink.start();
        Assert.assertTrue(LifecycleController.waitForOneOf(sink, LifecycleState.START_OR_ERROR, 5000));

        Transaction transaction = channel.getTransaction();
        transaction.begin();

        Event event = EventBuilder.withBody("test event 1", Charsets.UTF_8);
        for (int i = 0; i < 10; i++) {
            channel.put(event);
        }

        transaction.commit();
        transaction.close();

        for (int i = 0; i < 5; i++) {
            Sink.Status status = sink.process();
            Assert.assertEquals(Sink.Status.READY, status);
        }

        Assert.assertEquals(Sink.Status.BACKOFF, sink.process());

        sink.stop();
        Assert.assertTrue(LifecycleController.waitForOneOf(sink, LifecycleState.STOP_OR_ERROR, 5000));

        server.close();
    }

    @Test
    public void testSslWithCompression()
            throws InterruptedException, EventDeliveryException, InstantiationException, IllegalAccessException {
        setUpSink("deflate", 6);

        boolean bound = false;

        AvroSource source;
        Channel sourceChannel;
        int selectedPort;

        source = new AvroSource();
        sourceChannel = new MemoryChannel();

        Configurables.configure(sourceChannel, new Context());

        List<Channel> channels = new ArrayList<Channel>();
        channels.add(sourceChannel);

        ChannelSelector rcs = new ReplicatingChannelSelector();
        rcs.setChannels(channels);

        source.setChannelProcessor(new ChannelProcessor(rcs));

        Context context = new Context();
        context.put("port", port.toString());
        context.put("bind", hostname);
        context.put("threads", "50");
        context.put("compression-type", "deflate");
        context.put("ssl", String.valueOf(true));
        context.put("keystore", keyStore);
        context.put("keystore-password", "password");
        context.put("keystore-type", "PKCS12");

        Configurables.configure(source, context);

        source.start();

        Assert.assertTrue(
                "Reached start or error", LifecycleController.waitForOneOf(source, LifecycleState.START_OR_ERROR));
        Assert.assertEquals("Server is started", LifecycleState.START, source.getLifecycleState());

        Event event = EventBuilder.withBody("Hello avro", Charset.forName("UTF8"));

        context = createBaseContext();
        context.put("ssl", String.valueOf(true));
        context.put("trust-all-certs", String.valueOf(true));
        context.put("compression-type", "deflate");
        context.put("compression-level", Integer.toString(6));

        Configurables.configure(sink, context);
        sink.start();

        Transaction sickTransaction = channel.getTransaction();

        sickTransaction.begin();
        for (int i = 0; i < 10; i++) {
            channel.put(event);
        }
        sickTransaction.commit();
        sickTransaction.close();

        for (int i = 0; i < 5; i++) {
            Sink.Status status = sink.process();
            logger.debug("Calling Process " + i + " times:" + status);
            Assert.assertEquals(Sink.Status.READY, status);
        }

        sink.stop();

        Transaction sourceTransaction = sourceChannel.getTransaction();
        sourceTransaction.begin();

        Event sourceEvent = sourceChannel.take();
        Assert.assertNotNull(sourceEvent);
        Assert.assertEquals("Channel contained our event", "Hello avro", new String(sourceEvent.getBody()));
        sourceTransaction.commit();
        sourceTransaction.close();

        logger.debug("Round trip event:{}", sourceEvent);

        source.stop();
        Assert.assertTrue(
                "Reached stop or error", LifecycleController.waitForOneOf(source, LifecycleState.STOP_OR_ERROR));
        Assert.assertEquals("Server is stopped", LifecycleState.STOP, source.getLifecycleState());
    }

    @Test
    public void testSslSinkWithNonSslServer()
            throws InterruptedException, InstantiationException, IllegalAccessException {
        setUpSink();

        Server server = createServer(new MockAvroServer());
        server.start();

        Context context = createBaseContext();
        context.put("ssl", String.valueOf(true));
        context.put("trust-all-certs", String.valueOf(true));

        Configurables.configure(sink, context);

        boolean failed = doRequestWhenFailureExpected();

        server.close();

        if (!failed) {
            Assert.fail("SSL-enabled sink successfully connected to a non-SSL-enabled server, " + "that's wrong.");
        }

        SinkCounter sinkCounter = (SinkCounter) Whitebox.getInternalState(sink, "sinkCounter");
        Assert.assertEquals(1, sinkCounter.getEventWriteFail());
    }

    @Test
    public void testSslSinkWithNonTrustedCert()
            throws InterruptedException, InstantiationException, IllegalAccessException {
        setUpSink();

        Server server = createSslServer(new MockAvroServer());
        server.start();

        Context context = createBaseContext();
        context.put("ssl", String.valueOf(true));

        Configurables.configure(sink, context);

        boolean failed = doRequestWhenFailureExpected();

        server.close();

        if (!failed) {
            Assert.fail("SSL-enabled sink successfully connected to a server with an "
                    + "untrusted certificate when it should have failed");
        }
        SinkCounter sinkCounter = (SinkCounter) Whitebox.getInternalState(sink, "sinkCounter");
        Assert.assertEquals(1, sinkCounter.getEventWriteFail());
    }

    private boolean doRequestWhenFailureExpected() throws InterruptedException {
        sink.start();
        Assert.assertTrue(LifecycleController.waitForOneOf(sink, LifecycleState.START_OR_ERROR, 5000));

        Transaction transaction = channel.getTransaction();
        transaction.begin();

        Event event = EventBuilder.withBody("test event 1", Charsets.UTF_8);
        channel.put(event);

        transaction.commit();
        transaction.close();

        boolean failed;
        try {
            sink.process();
            failed = false;
        } catch (EventDeliveryException ex) {
            logger.info("Correctly failed to send event", ex);
            failed = true;
        }

        sink.stop();
        Assert.assertTrue(LifecycleController.waitForOneOf(sink, LifecycleState.STOP_OR_ERROR, 5000));

        return failed;
    }

    @Test
    public void testRequestWithNoCompression() throws InterruptedException, IOException, EventDeliveryException {
        doRequest(false, false, 6);
    }

    @Test
    public void testRequestWithCompressionOnClientAndServerOnLevel0()
            throws InterruptedException, IOException, EventDeliveryException {
        doRequest(true, true, 0);
    }

    @Test
    public void testRequestWithCompressionOnClientAndServerOnLevel1()
            throws InterruptedException, IOException, EventDeliveryException {
        doRequest(true, true, 1);
    }

    @Test
    public void testRequestWithCompressionOnClientAndServerOnLevel6()
            throws InterruptedException, IOException, EventDeliveryException {
        doRequest(true, true, 6);
    }

    @Test
    public void testRequestWithCompressionOnClientAndServerOnLevel9()
            throws InterruptedException, IOException, EventDeliveryException {
        doRequest(true, true, 9);
    }

    private void doRequest(boolean serverEnableCompression, boolean clientEnableCompression, int compressionLevel)
            throws InterruptedException, IOException, EventDeliveryException {
        if (clientEnableCompression) {
            setUpSink("deflate", compressionLevel);
        } else {
            setUpSink("none", compressionLevel);
        }

        boolean bound = false;

        AvroSource source;
        Channel sourceChannel;
        int selectedPort;

        source = new AvroSource();
        sourceChannel = new MemoryChannel();

        Configurables.configure(sourceChannel, new Context());

        List<Channel> channels = new ArrayList<Channel>();
        channels.add(sourceChannel);

        ChannelSelector rcs = new ReplicatingChannelSelector();
        rcs.setChannels(channels);

        source.setChannelProcessor(new ChannelProcessor(rcs));

        Context context = new Context();
        context.put("port", port.toString());
        context.put("bind", hostname);
        context.put("threads", "50");
        if (serverEnableCompression) {
            context.put("compression-type", "deflate");
        } else {
            context.put("compression-type", "none");
        }

        Configurables.configure(source, context);

        source.start();

        Assert.assertTrue(
                "Reached start or error", LifecycleController.waitForOneOf(source, LifecycleState.START_OR_ERROR));
        Assert.assertEquals("Server is started", LifecycleState.START, source.getLifecycleState());

        Event event = EventBuilder.withBody("Hello avro", Charset.forName("UTF8"));

        sink.start();

        Transaction sickTransaction = channel.getTransaction();

        sickTransaction.begin();
        for (int i = 0; i < 10; i++) {
            channel.put(event);
        }
        sickTransaction.commit();
        sickTransaction.close();

        for (int i = 0; i < 5; i++) {
            Sink.Status status = sink.process();
            logger.debug("Calling Process " + i + " times:" + status);
            Assert.assertEquals(Sink.Status.READY, status);
        }

        sink.stop();

        Transaction sourceTransaction = sourceChannel.getTransaction();
        sourceTransaction.begin();

        Event sourceEvent = sourceChannel.take();
        Assert.assertNotNull(sourceEvent);
        Assert.assertEquals("Channel contained our event", "Hello avro", new String(sourceEvent.getBody()));
        sourceTransaction.commit();
        sourceTransaction.close();

        logger.debug("Round trip event:{}", sourceEvent);

        source.stop();
        Assert.assertTrue(
                "Reached stop or error", LifecycleController.waitForOneOf(source, LifecycleState.STOP_OR_ERROR));
        Assert.assertEquals("Server is stopped", LifecycleState.STOP, source.getLifecycleState());
    }

    private static class MockAvroServer implements AvroSourceProtocol {

        @Override
        public Status append(AvroFlumeEvent event) {
            logger.debug("Received event:{}", event);
            return Status.OK;
        }

        @Override
        public Status appendBatch(List<AvroFlumeEvent> events) {
            logger.debug("Received event batch:{}", events);
            return Status.OK;
        }
    }

    private static class DelayMockAvroServer implements AvroSourceProtocol.Callback {

        private final AtomicLong delay;

        public DelayMockAvroServer(AtomicLong delay) {
            this.delay = delay;
        }

        private void sleep() throws IOException {
            try {
                Thread.sleep(delay.get());
            } catch (InterruptedException e) {
                throw new IOException("Interrupted while sleeping", e);
            }
        }

        @Override
        public Status append(AvroFlumeEvent event) {
            logger.debug("Received event:{}; delaying for {}ms", event, delay);
            try {
                sleep();
            } catch (IOException e) {
                logger.debug("IOException detected");
            }
            return Status.OK;
        }

        @Override
        public void append(AvroFlumeEvent event, org.apache.avro.ipc.Callback<Status> status) throws IOException {
            logger.debug("Received event:{}; delaying for {}ms", event, delay);
            sleep();
        }

        @Override
        public Status appendBatch(List<AvroFlumeEvent> events) {
            logger.debug("Received event batch:{}; delaying for {}ms", events, delay);
            try {
                sleep();
            } catch (IOException e) {
                logger.debug("IOException detected");
            }
            return Status.OK;
        }

        @Override
        public void appendBatch(List<AvroFlumeEvent> events, org.apache.avro.ipc.Callback<Status> status)
                throws IOException {
            logger.debug("Received event batch:{}; delaying for {}ms", events, delay);
            sleep();
        }
    }

    private Server createSslServer(AvroSourceProtocol protocol) throws InterruptedException {
        return newNettyServer(
                new SpecificResponder(AvroSourceProtocol.class, protocol),
                new InetSocketAddress(hostname, port),
                (ch) -> {
                    ChannelPipeline pipeline = ch.pipeline();
                    SSLEngine engine = createSSLEngine();
                    engine.setUseClientMode(false);
                    pipeline.addLast("ssl", new SslHandler(engine));
                });
    }

    private SSLEngine createSSLEngine() {
        String keystorePassword = "password";
        String keystoreType = "PKCS12";
        try {
            KeyStore ks = KeyStore.getInstance(keystoreType);
            try (InputStream in = new FileInputStream(keyStore)) {
                ks.load(in, keystorePassword.toCharArray());
            }

            // Set up key manager factory to use our key store
            KeyManagerFactory kmf = KeyManagerFactory.getInstance(getAlgorithm());
            kmf.init(ks, keystorePassword.toCharArray());

            SSLContext sslContext = SSLContext.getInstance("TLS");
            sslContext.init(kmf.getKeyManagers(), null, null);
            return sslContext.createSSLEngine();
        } catch (Exception ex) {
            throw new RuntimeException("Cannot create SSL Engine", ex);
        }
    }

    private String getAlgorithm() {
        String algorithm = Security.getProperty("ssl.KeyManagerFactory.algorithm");
        if (algorithm == null) {
            algorithm = "SunX509";
        }
        return algorithm;
    }
}
