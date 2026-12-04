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
package org.apache.flume.source.spooldir;

import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.BASENAME_HEADER;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.BASENAME_HEADER_KEY;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.BATCH_SIZE;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.BUFFER_MAX_LINE_LENGTH;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.CONSUME_ORDER;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DECODE_ERROR_POLICY;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_BASENAME_HEADER;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_BASENAME_HEADER_KEY;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_BATCH_SIZE;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_CONSUME_ORDER;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_DECODE_ERROR_POLICY;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_DELETE_POLICY;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_DESERIALIZER;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_FILENAME_HEADER_KEY;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_FILE_HEADER;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_IGNORE_PAT;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_INCLUDE_PAT;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_INPUT_CHARSET;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_MAX_BACKOFF;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_POLL_DELAY;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_RECURSIVE_DIRECTORY_SEARCH;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_SPOOLED_FILE_SUFFIX;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_TRACKER_DIR;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DEFAULT_TRACKING_POLICY;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DELETE_POLICY;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.DESERIALIZER;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.FILENAME_HEADER;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.FILENAME_HEADER_KEY;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.IGNORE_PAT;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.INCLUDE_PAT;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.INPUT_CHARSET;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.MAX_BACKOFF;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.POLL_DELAY;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.RECURSIVE_DIRECTORY_SEARCH;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.SPOOLED_FILE_SUFFIX;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.SPOOL_DIRECTORY;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.TRACKER_DIR;
import static org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.TRACKING_POLICY;

import aQute.bnd.annotation.Resolution;
import aQute.bnd.annotation.spi.ServiceProvider;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Throwables;
import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.flume.Context;
import org.apache.flume.EventDrivenSource;
import org.apache.flume.FlumeException;
import org.apache.flume.Source;
import org.apache.flume.conf.BatchSizeSupported;
import org.apache.flume.conf.Configurable;
import org.apache.flume.event.Event;
import org.apache.flume.exception.ChannelException;
import org.apache.flume.exception.ChannelFullException;
import org.apache.flume.instrumentation.SourceCounter;
import org.apache.flume.serialization.DecodeErrorPolicy;
import org.apache.flume.serialization.LineDeserializer;
import org.apache.flume.source.AbstractSource;
import org.apache.flume.source.spooldir.SpoolDirectorySourceConfigurationConstants.ConsumeOrder;
import org.apache.flume.spi.AbstractComponentProvider;
import org.apache.flume.spi.SourceProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SpoolDirectorySource extends AbstractSource
        implements Configurable, EventDrivenSource, BatchSizeSupported {

    private static final Logger logger = LoggerFactory.getLogger(SpoolDirectorySource.class);

    /* Config options */
    private String completedSuffix;
    private String spoolDirectory;
    private boolean fileHeader;
    private String fileHeaderKey;
    private boolean basenameHeader;
    private String basenameHeaderKey;
    private int batchSize;
    private String includePattern;
    private String ignorePattern;
    private String trackerDirPath;
    private String deserializerType;
    private Context deserializerContext;
    private String deletePolicy;
    private String inputCharset;
    private DecodeErrorPolicy decodeErrorPolicy;
    private volatile boolean hasFatalError = false;

    private SourceCounter sourceCounter;
    ReliableSpoolingFileEventReader reader;
    private ScheduledExecutorService executor;
    private boolean backoff = true;
    private boolean hitChannelException = false;
    private boolean hitChannelFullException = false;
    private int maxBackoff;
    private ConsumeOrder consumeOrder;
    private int pollDelay;
    private boolean recursiveDirectorySearch;
    private String trackingPolicy;

    @Override
    public synchronized void start() {
        logger.info("SpoolDirectorySource source starting with directory: {}", spoolDirectory);

        executor = Executors.newSingleThreadScheduledExecutor();

        File directory = new File(spoolDirectory);
        try {
            reader = new ReliableSpoolingFileEventReader.Builder()
                    .spoolDirectory(directory)
                    .completedSuffix(completedSuffix)
                    .includePattern(includePattern)
                    .ignorePattern(ignorePattern)
                    .trackerDirPath(trackerDirPath)
                    .annotateFileName(fileHeader)
                    .fileNameHeader(fileHeaderKey)
                    .annotateBaseName(basenameHeader)
                    .baseNameHeader(basenameHeaderKey)
                    .deserializerType(deserializerType)
                    .deserializerContext(deserializerContext)
                    .deletePolicy(deletePolicy)
                    .inputCharset(inputCharset)
                    .decodeErrorPolicy(decodeErrorPolicy)
                    .consumeOrder(consumeOrder)
                    .recursiveDirectorySearch(recursiveDirectorySearch)
                    .trackingPolicy(trackingPolicy)
                    .sourceCounter(sourceCounter)
                    .build();
        } catch (IOException ioe) {
            throw new FlumeException("Error instantiating spooling event parser", ioe);
        }

        Runnable runner = new SpoolDirectoryRunnable(reader, sourceCounter);
        executor.scheduleWithFixedDelay(runner, 0, pollDelay, TimeUnit.MILLISECONDS);

        super.start();
        logger.debug("SpoolDirectorySource source started");
        sourceCounter.start();
    }

    @Override
    public synchronized void stop() {
        executor.shutdown();
        try {
            executor.awaitTermination(10L, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            logger.info("Interrupted while awaiting termination", ex);
        }
        executor.shutdownNow();

        super.stop();
        sourceCounter.stop();
        logger.info("SpoolDir source {} stopped. Metrics: {}", getName(), sourceCounter);
    }

    @Override
    public String toString() {
        return "Spool Directory source " + getName() + ": { spoolDir: " + spoolDirectory + " }";
    }

    @Override
    public synchronized void configure(Context context) {
        spoolDirectory = context.getString(SPOOL_DIRECTORY);
        Preconditions.checkState(spoolDirectory != null, "Configuration must specify a spooling directory");

        completedSuffix = context.getString(SPOOLED_FILE_SUFFIX, DEFAULT_SPOOLED_FILE_SUFFIX);
        deletePolicy = context.getString(DELETE_POLICY, DEFAULT_DELETE_POLICY);
        fileHeader = context.getBoolean(FILENAME_HEADER, DEFAULT_FILE_HEADER);
        fileHeaderKey = context.getString(FILENAME_HEADER_KEY, DEFAULT_FILENAME_HEADER_KEY);
        basenameHeader = context.getBoolean(BASENAME_HEADER, DEFAULT_BASENAME_HEADER);
        basenameHeaderKey = context.getString(BASENAME_HEADER_KEY, DEFAULT_BASENAME_HEADER_KEY);
        batchSize = context.getInteger(BATCH_SIZE, DEFAULT_BATCH_SIZE);
        inputCharset = context.getString(INPUT_CHARSET, DEFAULT_INPUT_CHARSET);
        decodeErrorPolicy =
                DecodeErrorPolicy.valueOf(context.getString(DECODE_ERROR_POLICY, DEFAULT_DECODE_ERROR_POLICY)
                        .toUpperCase(Locale.ENGLISH));

        includePattern = context.getString(INCLUDE_PAT, DEFAULT_INCLUDE_PAT);
        ignorePattern = context.getString(IGNORE_PAT, DEFAULT_IGNORE_PAT);
        trackerDirPath = context.getString(TRACKER_DIR, DEFAULT_TRACKER_DIR);

        deserializerType = context.getString(DESERIALIZER, DEFAULT_DESERIALIZER);
        deserializerContext = new Context(context.getSubProperties(DESERIALIZER + "."));

        consumeOrder = ConsumeOrder.valueOf(context.getString(CONSUME_ORDER, DEFAULT_CONSUME_ORDER.toString())
                .toUpperCase(Locale.ENGLISH));

        pollDelay = context.getInteger(POLL_DELAY, DEFAULT_POLL_DELAY);

        recursiveDirectorySearch = context.getBoolean(RECURSIVE_DIRECTORY_SEARCH, DEFAULT_RECURSIVE_DIRECTORY_SEARCH);

        // "Hack" to support backwards compatibility with previous generation of
        // spooling directory source, which did not support deserializers
        Integer bufferMaxLineLength = context.getInteger(BUFFER_MAX_LINE_LENGTH);
        if (bufferMaxLineLength != null
                && deserializerType != null
                && deserializerType.equalsIgnoreCase(DEFAULT_DESERIALIZER)) {
            deserializerContext.put(LineDeserializer.MAXLINE_KEY, bufferMaxLineLength.toString());
        }

        maxBackoff = context.getInteger(MAX_BACKOFF, DEFAULT_MAX_BACKOFF);
        if (sourceCounter == null) {
            sourceCounter = new SourceCounter(getName());
        }
        trackingPolicy = context.getString(TRACKING_POLICY, DEFAULT_TRACKING_POLICY);
    }

    @VisibleForTesting
    protected boolean hasFatalError() {
        return hasFatalError;
    }

    /**
     * The class always backs off, this exists only so that we can test without
     * taking a really long time.
     *
     * @param backoff - whether the source should backoff if the channel is full
     */
    @VisibleForTesting
    protected void setBackOff(boolean backoff) {
        this.backoff = backoff;
    }

    @VisibleForTesting
    protected boolean didHitChannelException() {
        return hitChannelException;
    }

    @VisibleForTesting
    protected boolean didHitChannelFullException() {
        return hitChannelFullException;
    }

    @VisibleForTesting
    protected SourceCounter getSourceCounter() {
        return sourceCounter;
    }

    @VisibleForTesting
    protected boolean getRecursiveDirectorySearch() {
        return recursiveDirectorySearch;
    }

    @Override
    public long getBatchSize() {
        return batchSize;
    }

    @VisibleForTesting
    protected class SpoolDirectoryRunnable implements Runnable {
        private ReliableSpoolingFileEventReader reader;
        private SourceCounter sourceCounter;

        public SpoolDirectoryRunnable(ReliableSpoolingFileEventReader reader, SourceCounter sourceCounter) {
            this.reader = reader;
            this.sourceCounter = sourceCounter;
        }

        @Override
        public void run() {
            int backoffInterval = 250;
            boolean readingEvents = false;
            try {
                while (!Thread.interrupted()) {
                    readingEvents = true;
                    List<Event> events = reader.readEvents(batchSize);
                    readingEvents = false;
                    if (events.isEmpty()) {
                        break;
                    }
                    sourceCounter.addToEventReceivedCount(events.size());
                    sourceCounter.incrementAppendBatchReceivedCount();

                    try {
                        getChannelProcessor().processEventBatch(events);
                        reader.commit();
                    } catch (ChannelFullException ex) {
                        logger.warn("The channel is full, and cannot write data now. The "
                                + "source will try again after " + backoffInterval + " milliseconds");
                        sourceCounter.incrementChannelWriteFail();
                        hitChannelFullException = true;
                        backoffInterval = waitAndGetNewBackoffInterval(backoffInterval);
                        continue;
                    } catch (ChannelException ex) {
                        logger.warn("The channel threw an exception, and cannot write data now. The "
                                + "source will try again after "
                                + backoffInterval + " milliseconds");
                        sourceCounter.incrementChannelWriteFail();
                        hitChannelException = true;
                        backoffInterval = waitAndGetNewBackoffInterval(backoffInterval);
                        continue;
                    }
                    backoffInterval = 250;
                    sourceCounter.addToEventAcceptedCount(events.size());
                    sourceCounter.incrementAppendBatchAcceptedCount();
                }
            } catch (Throwable t) {
                logger.error(
                        "FATAL: " + SpoolDirectorySource.this.toString() + ": "
                                + "Uncaught exception in SpoolDirectorySource thread. "
                                + "Restart or reconfigure Flume to continue processing.",
                        t);
                if (readingEvents) {
                    sourceCounter.incrementEventReadFail();
                } else {
                    sourceCounter.incrementGenericProcessingFail();
                }
                hasFatalError = true;
                Throwables.propagate(t);
            }
        }

        private int waitAndGetNewBackoffInterval(int backoffInterval) throws InterruptedException {
            if (backoff) {
                TimeUnit.MILLISECONDS.sleep(backoffInterval);
                backoffInterval = backoffInterval << 1;
                backoffInterval = backoffInterval >= maxBackoff ? maxBackoff : backoffInterval;
            }
            return backoffInterval;
        }
    }

    /**
     * Provides the {@code spooldir} source type.
     */
    @ServiceProvider(value = SourceProvider.class, resolution = Resolution.OPTIONAL)
    public static final class Provider extends AbstractComponentProvider<Source> implements SourceProvider {

        public Provider() {
            super("spooldir", SpoolDirectorySource.class);
        }
    }
}
