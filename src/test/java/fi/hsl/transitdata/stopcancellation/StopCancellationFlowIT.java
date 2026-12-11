package fi.hsl.transitdata.stopcancellation;

import com.google.transit.realtime.GtfsRealtime;
import com.google.transit.realtime.GtfsRealtime.TripUpdate.StopTimeUpdate.ScheduleRelationship;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import fi.hsl.common.config.ConfigParser;
import fi.hsl.common.gtfsrt.FeedMessageFactory;
import fi.hsl.common.pulsar.PulsarApplication;
import fi.hsl.common.transitdata.TransitdataProperties;
import fi.hsl.common.transitdata.TransitdataProperties.ProtobufSchema;
import fi.hsl.common.transitdata.proto.InternalMessages;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.testcontainers.containers.PulsarContainer;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

/**
 * End-to-end test against a real Pulsar broker: the application is wired like {@link Main}, with only the broker
 * address, the topic names and the throttling duration overridden.
 */
public class StopCancellationFlowIT {
    // Same broker line as the pulsar-client version used by transitdata-common
    private static final DockerImageName PULSAR_IMAGE = DockerImageName.parse("apachepulsar/pulsar:3.0.7");
    private static final long EVENT_TIME_MS = 1_577_870_000_456L;
    private static final long TRIP_UPDATE_TIMESTAMP = 1_577_869_999L;

    private static PulsarContainer pulsar;
    private static PulsarClient client;

    private PulsarApplication app;
    private Thread appThread;
    private Producer<byte[]> cancellationProducer;
    private Producer<byte[]> tripUpdateProducer;
    private Consumer<byte[]> outputConsumer;

    @BeforeClass
    public static void startPulsar() throws Exception {
        pulsar = new PulsarContainer(PULSAR_IMAGE);
        pulsar.start();
        client = PulsarClient.builder().serviceUrl(pulsar.getPulsarBrokerUrl()).build();
    }

    @AfterClass
    public static void stopPulsar() throws Exception {
        if (client != null) {
            client.close();
        }
        if (pulsar != null) {
            pulsar.stop();
        }
    }

    @Before
    public void startApplication() throws Exception {
        String suffix = UUID.randomUUID().toString();
        String cancellationTopic = "persistent://public/default/stop-cancellation-" + suffix;
        String tripUpdateTopic = "persistent://public/default/trip-update-raw-" + suffix;
        String outputTopic = "persistent://public/default/trip-update-" + suffix;

        outputConsumer = client.newConsumer().topic(outputTopic).subscriptionName("it-verifier")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe();

        URI broker = URI.create(pulsar.getPulsarBrokerUrl());
        Config overrides = ConfigFactory.parseMap(Map.of("pulsar.host", broker.getHost(), "pulsar.port",
                broker.getPort(), "pulsar.consumer.topics", cancellationTopic + "," + tripUpdateTopic,
                "pulsar.producer.topic", outputTopic, "processor.futureTripUpdateSendDuration", "1 second"));
        Config config = overrides.withFallback(ConfigParser.createConfig()).resolve();

        app = PulsarApplication.newInstance(config);
        MessageRouter router = new MessageRouter(app.getContext());
        appThread = new Thread(() -> {
            try {
                app.launchWithHandler(router);
            } catch (Exception e) {
                // launchWithHandler ends with an exception when the application is closed in tearDown
            }
        }, "stop-cancellation-it");
        appThread.setDaemon(true);
        appThread.start();

        cancellationProducer = client.newProducer().topic(cancellationTopic).create();
        tripUpdateProducer = client.newProducer().topic(tripUpdateTopic).create();
    }

    @After
    public void stopApplication() throws Exception {
        if (cancellationProducer != null) {
            cancellationProducer.close();
        }
        if (tripUpdateProducer != null) {
            tripUpdateProducer.close();
        }
        if (outputConsumer != null) {
            outputConsumer.close();
        }
        if (app != null) {
            app.close();
        }
        if (appThread != null) {
            appThread.join(TimeUnit.SECONDS.toMillis(10));
        }
    }

    private static InternalMessages.StopCancellations stopCancellations() {
        ZoneId timezone = ZoneId.of("Europe/Helsinki");
        LocalDate day = LocalDate.of(2020, 1, 1);
        return InternalMessages.StopCancellations.newBuilder()
                .addAffectedJourneyPatterns(InternalMessages.JourneyPattern.newBuilder().setJourneyPatternId("JP")
                        .addStops(InternalMessages.JourneyPattern.Stop.newBuilder().setStopId("A").setStopSequence(1))
                        .addStops(InternalMessages.JourneyPattern.Stop.newBuilder().setStopId("B").setStopSequence(2))
                        .addTrips(InternalMessages.TripInfo.newBuilder().setTripId("T").setRouteId("1001")
                                .setOperatingDay("20200101").setStartTime("12:00:00").setDirectionId(1)))
                .addStopCancellations(InternalMessages.StopCancellations.StopCancellation.newBuilder()
                        .setCause(InternalMessages.StopCancellations.Cause.CLOSED_STOP).setStopId("A")
                        .setValidFromUnixS(day.atTime(11, 0).atZone(timezone).toEpochSecond())
                        .setValidToUnixS(day.atTime(13, 0).atZone(timezone).toEpochSecond())
                        .addAffectedJourneyPatternIds("JP"))
                .build();
    }

    private static byte[] tripUpdateFeed(String entityId, String... stopIds) {
        GtfsRealtime.TripUpdate.Builder tripUpdate = GtfsRealtime.TripUpdate.newBuilder()
                .setTimestamp(TRIP_UPDATE_TIMESTAMP).setTrip(GtfsRealtime.TripDescriptor.newBuilder().setRouteId("1001")
                        .setStartDate("20200101").setStartTime("12:00:00").setDirectionId(0));
        for (String stopId : stopIds) {
            tripUpdate.addStopTimeUpdate(GtfsRealtime.TripUpdate.StopTimeUpdate.newBuilder().setStopId(stopId)
                    .setArrival(GtfsRealtime.TripUpdate.StopTimeEvent.newBuilder().setDelay(60)));
        }
        return FeedMessageFactory.createDifferentialFeedMessage(entityId, tripUpdate.build(), TRIP_UPDATE_TIMESTAMP)
                .toByteArray();
    }

    private static void send(Producer<byte[]> producer, String key, byte[] payload, ProtobufSchema schema)
            throws Exception {
        producer.newMessage().key(key).value(payload).eventTime(EVENT_TIME_MS)
                .property(TransitdataProperties.KEY_PROTOBUF_SCHEMA, schema.toString()).send();
    }

    private GtfsRealtime.FeedMessage receive(String expectedKey) throws Exception {
        Message<byte[]> output = outputConsumer.receive(30, TimeUnit.SECONDS);
        assertNotNull("no trip update was produced", output);
        assertEquals(expectedKey, output.getKey());
        assertEquals(EVENT_TIME_MS, output.getEventTime());
        assertEquals(ProtobufSchema.GTFS_TripUpdate.toString(),
                output.getProperty(TransitdataProperties.KEY_PROTOBUF_SCHEMA));
        GtfsRealtime.FeedMessage feed = GtfsRealtime.FeedMessage.parseFrom(output.getData());
        assertEquals(GtfsRealtime.FeedHeader.Incrementality.DIFFERENTIAL, feed.getHeader().getIncrementality());
        assertEquals(1, feed.getEntityCount());
        assertEquals(expectedKey, feed.getEntity(0).getId());
        return feed;
    }

    private void assertNoMoreOutput() throws Exception {
        assertNull("unexpected output message", outputConsumer.receive(3, TimeUnit.SECONDS));
    }

    @Test
    public void tripUpdateWithoutCancellationsIsForwardedWithMessageKeyAsEntityId() throws Exception {
        send(tripUpdateProducer, "key-1", tripUpdateFeed("entity-1", "A", "B"), ProtobufSchema.GTFS_TripUpdate);

        GtfsRealtime.FeedMessage feed = receive("key-1");
        assertEquals(TRIP_UPDATE_TIMESTAMP, feed.getHeader().getTimestamp());
        assertEquals(GtfsRealtime.FeedMessage.parseFrom(tripUpdateFeed("key-1", "A", "B")).getEntity(0),
                feed.getEntity(0));
        assertNoMoreOutput();
    }

    @Test
    public void stopCancellationProducesTripUpdateAndIsAppliedToLaterTripUpdates() throws Exception {
        send(cancellationProducer, "c", stopCancellations().toByteArray(), ProtobufSchema.StopCancellations);

        GtfsRealtime.FeedMessage generated = receive("T");
        assertEquals(EVENT_TIME_MS / 1000, generated.getHeader().getTimestamp());
        GtfsRealtime.TripUpdate noData = generated.getEntity(0).getTripUpdate();
        assertEquals(2, noData.getStopTimeUpdateCount());
        assertEquals(ScheduleRelationship.SKIPPED, noData.getStopTimeUpdate(0).getScheduleRelationship());
        assertEquals(ScheduleRelationship.NO_DATA, noData.getStopTimeUpdate(1).getScheduleRelationship());

        send(tripUpdateProducer, "T", tripUpdateFeed("T", "A", "B"), ProtobufSchema.GTFS_TripUpdate);

        GtfsRealtime.TripUpdate applied = receive("T").getEntity(0).getTripUpdate();
        assertEquals(ScheduleRelationship.SKIPPED, applied.getStopTimeUpdate(0).getScheduleRelationship());
        assertEquals(ScheduleRelationship.SCHEDULED, applied.getStopTimeUpdate(1).getScheduleRelationship());
        assertNoMoreOutput();
    }

    @Test
    public void invalidMessagesAreSkippedAndProcessingContinues() throws Exception {
        byte[] valid = tripUpdateFeed("ok", "A", "B");
        GtfsRealtime.FeedMessage feed = GtfsRealtime.FeedMessage.parseFrom(valid);

        // no schema property, unexpected schema, broken protobuf, two entities, entity without trip update, no event time
        tripUpdateProducer.newMessage().key("k").value(valid).eventTime(EVENT_TIME_MS).send();
        send(tripUpdateProducer, "k", valid, ProtobufSchema.GTFS_ServiceAlert);
        send(tripUpdateProducer, "k", new byte[]{(byte) 0xff, 0x01}, ProtobufSchema.GTFS_TripUpdate);
        send(tripUpdateProducer, "k", feed.toBuilder().addEntity(feed.getEntity(0)).build().toByteArray(),
                ProtobufSchema.GTFS_TripUpdate);
        send(tripUpdateProducer, "k",
                feed.toBuilder().setEntity(0, GtfsRealtime.FeedEntity.newBuilder().setId("k")).build().toByteArray(),
                ProtobufSchema.GTFS_TripUpdate);
        tripUpdateProducer.newMessage().key("k").value(valid)
                .property(TransitdataProperties.KEY_PROTOBUF_SCHEMA, ProtobufSchema.GTFS_TripUpdate.toString()).send();

        send(tripUpdateProducer, "ok", valid, ProtobufSchema.GTFS_TripUpdate);

        receive("ok");
        assertNoMoreOutput();
    }
}
