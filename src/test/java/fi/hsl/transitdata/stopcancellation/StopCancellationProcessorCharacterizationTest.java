package fi.hsl.transitdata.stopcancellation;

import com.google.transit.realtime.GtfsRealtime;
import com.google.transit.realtime.GtfsRealtime.TripUpdate.StopTimeUpdate.ScheduleRelationship;
import fi.hsl.common.transitdata.proto.InternalMessages;
import fi.hsl.transitdata.stopcancellation.models.TripUpdateWithId;
import org.junit.Before;
import org.junit.Test;

import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Pins the behavior the processor has today, including the parts that look unintended.
 */
public class StopCancellationProcessorCharacterizationTest {
    private static final ZoneId TIMEZONE = ZoneId.of("Europe/Helsinki");
    private static final long TIMESTAMP = 1_577_870_000L;

    private StopCancellationProcessor processor;

    @Before
    public void setup() {
        processor = new StopCancellationProcessor(TIMEZONE, Duration.ofHours(2), Duration.ofDays(3));
    }

    private static long epoch(int day, int hour) {
        return LocalDate.of(2020, 1, day).atTime(hour, 0).atZone(TIMEZONE).toEpochSecond();
    }

    private static InternalMessages.TripInfo trip(String id, String route, String startTime) {
        return InternalMessages.TripInfo.newBuilder().setTripId(id).setRouteId(route).setOperatingDay("20200101")
                .setStartTime(startTime).setDirectionId(1).build();
    }

    private static InternalMessages.JourneyPattern pattern(String id, InternalMessages.TripInfo... trips) {
        // Stops are deliberately out of order: the output must follow the stop sequence
        return InternalMessages.JourneyPattern.newBuilder().setJourneyPatternId(id)
                .addStops(InternalMessages.JourneyPattern.Stop.newBuilder().setStopId("C").setStopSequence(3))
                .addStops(InternalMessages.JourneyPattern.Stop.newBuilder().setStopId("A").setStopSequence(1))
                .addStops(InternalMessages.JourneyPattern.Stop.newBuilder().setStopId("B").setStopSequence(2))
                .addAllTrips(Arrays.asList(trips)).build();
    }

    private static InternalMessages.StopCancellations.StopCancellation closedStop(String stopId, long from, long to,
            String... patternIds) {
        return InternalMessages.StopCancellations.StopCancellation.newBuilder()
                .setCause(InternalMessages.StopCancellations.Cause.CLOSED_STOP).setStopId(stopId)
                .setValidFromUnixS(from).setValidToUnixS(to).addAllAffectedJourneyPatternIds(Arrays.asList(patternIds))
                .build();
    }

    private static InternalMessages.StopCancellations.StopCancellation detour(String stopId,
            InternalMessages.TripInfo trip, String patternId) {
        return InternalMessages.StopCancellations.StopCancellation.newBuilder()
                .setCause(InternalMessages.StopCancellations.Cause.JOURNEY_DETOUR).setStopId(stopId)
                .setAffectedTrip(trip).addAffectedJourneyPatternIds(patternId).build();
    }

    private static GtfsRealtime.TripUpdate tripUpdate(String route, String startTime, String... stopIds) {
        GtfsRealtime.TripUpdate.Builder builder = GtfsRealtime.TripUpdate.newBuilder().setTimestamp(TIMESTAMP)
                .setTrip(GtfsRealtime.TripDescriptor.newBuilder().setRouteId(route).setStartDate("20200101")
                        .setStartTime(startTime).setDirectionId(0));
        for (String stopId : stopIds) {
            builder.addStopTimeUpdate(GtfsRealtime.TripUpdate.StopTimeUpdate.newBuilder().setStopId(stopId)
                    .setArrival(GtfsRealtime.TripUpdate.StopTimeEvent.newBuilder().setDelay(60)));
        }
        return builder.build();
    }

    private static List<String> stops(GtfsRealtime.TripUpdate tripUpdate) {
        return tripUpdate.getStopTimeUpdateList().stream()
                .map(update -> update.getStopId() + ":" + update.getScheduleRelationship())
                .collect(Collectors.toList());
    }

    private List<TripUpdateWithId> futureTripUpdates() {
        return new ArrayList<>(processor.getStopCancellationTripUpdates(TIMESTAMP));
    }

    @Test
    public void tripUpdateIsReturnedAsIsWhenThereAreNoCancellations() {
        GtfsRealtime.TripUpdate input = tripUpdate("1001", "12:00:00", "A");
        assertSame(input, processor.applyStopCancellations(input));
    }

    @Test
    public void tripUpdateWithoutStopTimeUpdatesIsReturnedAsIs() {
        processor.updateStopCancellations(InternalMessages.StopCancellations.newBuilder()
                .addAffectedJourneyPatterns(pattern("JP", trip("T", "1001", "12:00:00")))
                .addStopCancellations(closedStop("A", epoch(1, 11), epoch(1, 13), "JP")).build());

        GtfsRealtime.TripUpdate input = tripUpdate("1001", "12:00:00");
        assertSame(input, processor.applyStopCancellations(input));
    }

    @Test
    public void missingStopsAreFilledWithNoDataInStopSequenceOrder() {
        processor.updateStopCancellations(InternalMessages.StopCancellations.newBuilder()
                .addAffectedJourneyPatterns(pattern("JP", trip("T", "1001", "12:00:00")))
                .addStopCancellations(closedStop("B", epoch(1, 11), epoch(1, 13), "JP")).build());

        // X is not in the journey pattern and is dropped from the output
        GtfsRealtime.TripUpdate output = processor
                .applyStopCancellations(tripUpdate("1001", "12:00:00", "X", "C", "B"));

        assertEquals(Arrays.asList("A:NO_DATA", "B:SKIPPED", "C:SCHEDULED"), stops(output));
        assertEquals("arrival of a skipped stop is kept", 60, output.getStopTimeUpdate(1).getArrival().getDelay());
        assertEquals(TIMESTAMP, output.getTimestamp());
    }

    @Test
    public void validityBoundsAreExclusive() {
        processor.updateStopCancellations(InternalMessages.StopCancellations.newBuilder()
                .addAffectedJourneyPatterns(pattern("JP", trip("from", "1001", "11:00:00"),
                        trip("inside", "1001", "11:00:01"), trip("to", "1001", "13:00:00")))
                .addStopCancellations(closedStop("A", epoch(1, 11), epoch(1, 13), "JP")).build());

        assertEquals(Arrays.asList("inside"),
                futureTripUpdates().stream().map(update -> update.id).collect(Collectors.toList()));
    }

    @Test
    public void journeyDetourAffectsOnlyTheGivenTrip() {
        InternalMessages.TripInfo detoured = trip("T1", "1001", "12:00:00");
        processor.updateStopCancellations(InternalMessages.StopCancellations.newBuilder()
                .addAffectedJourneyPatterns(pattern("JP", detoured, trip("T2", "1001", "12:30:00")))
                .addStopCancellations(detour("B", detoured, "JP")).build());

        assertEquals(Arrays.asList("A:SCHEDULED", "B:SKIPPED", "C:SCHEDULED"),
                stops(processor.applyStopCancellations(tripUpdate("1001", "12:00:00", "A", "B", "C"))));
        assertEquals(Arrays.asList("A:SCHEDULED", "B:SCHEDULED", "C:SCHEDULED"),
                stops(processor.applyStopCancellations(tripUpdate("1001", "12:30:00", "A", "B", "C"))));
    }

    @Test
    public void severalCancellationsOfOneTripAreAllApplied() {
        processor.updateStopCancellations(InternalMessages.StopCancellations.newBuilder()
                .addAffectedJourneyPatterns(pattern("JP", trip("T", "1001", "12:00:00")))
                .addStopCancellations(closedStop("A", epoch(1, 11), epoch(1, 13), "JP"))
                .addStopCancellations(closedStop("C", epoch(1, 11), epoch(1, 13), "JP")).build());

        assertEquals(Arrays.asList("A:SKIPPED", "B:SCHEDULED", "C:SKIPPED"),
                stops(processor.applyStopCancellations(tripUpdate("1001", "12:00:00", "A", "B", "C"))));
    }

    @Test
    public void routeVariantIsNormalizedAndTrainGetsRailEntityId() {
        processor.updateStopCancellations(InternalMessages.StopCancellations.newBuilder()
                .addAffectedJourneyPatterns(
                        pattern("JP", trip("bus", "1008 3", "12:00:00"), trip("train", "3001Z3", "12:30:00")))
                .addStopCancellations(closedStop("A", epoch(1, 11), epoch(1, 13), "JP")).build());

        List<TripUpdateWithId> updates = futureTripUpdates();

        assertEquals(2, updates.size());
        assertEquals("bus", updates.get(0).id);
        assertEquals("1008", updates.get(0).tripUpdate.getTrip().getRouteId());
        assertEquals("rail_3001Z-20200101-12:30:00-0", updates.get(1).id);
        assertEquals(TIMESTAMP, updates.get(1).tripUpdate.getTimestamp());
        assertEquals(Arrays.asList("A:SKIPPED", "B:NO_DATA", "C:NO_DATA"), stops(updates.get(1).tripUpdate));
    }

    @Test
    public void tripStartingAfterMidnightIsMatchedOnTheNextDayAndSortedLast() {
        processor.updateStopCancellations(InternalMessages.StopCancellations.newBuilder()
                .addAffectedJourneyPatterns(
                        pattern("JP", trip("night", "1001", "25:30:00"), trip("evening", "1001", "23:30:00")))
                .addStopCancellations(closedStop("A", epoch(1, 23), epoch(2, 3), "JP")).build());

        assertEquals(Arrays.asList("evening", "night"),
                futureTripUpdates().stream().map(update -> update.id).collect(Collectors.toList()));
    }

    @Test
    public void tripThatAlreadySentTripUpdatesGetsNoGeneratedTripUpdate() {
        processor.applyStopCancellations(tripUpdate("1001", "12:00:00", "A", "B", "C"));
        processor.updateStopCancellations(InternalMessages.StopCancellations.newBuilder()
                .addAffectedJourneyPatterns(pattern("JP", trip("T", "1001", "12:00:00")))
                .addStopCancellations(closedStop("A", epoch(1, 11), epoch(1, 13), "JP")).build());

        assertTrue(futureTripUpdates().isEmpty());
    }

    @Test
    public void withdrawnCancellationIsRepeatedOnEveryUpdateUntilCacheExpires() {
        processor.updateStopCancellations(InternalMessages.StopCancellations.newBuilder()
                .addAffectedJourneyPatterns(pattern("JP", trip("T", "1001", "12:00:00")))
                .addStopCancellations(closedStop("A", epoch(1, 11), epoch(1, 13), "JP")).build());
        assertEquals(1, futureTripUpdates().size());

        processor.updateStopCancellations(InternalMessages.StopCancellations.getDefaultInstance());

        for (int i = 0; i < 2; i++) {
            List<TripUpdateWithId> updates = futureTripUpdates();
            assertEquals(1, updates.size());
            assertEquals("T", updates.get(0).id);
            GtfsRealtime.TripUpdate.StopTimeUpdate only = updates.get(0).tripUpdate.getStopTimeUpdate(0);
            assertEquals(1, only.getStopSequence());
            assertEquals(ScheduleRelationship.SCHEDULED, only.getScheduleRelationship());
        }
    }

    @Test
    public void tripVisitingSameStopTwiceIsRejected() {
        // Current limitation: a trip update with a repeated stop id fails when the trip has a stop cancellation
        processor.updateStopCancellations(InternalMessages.StopCancellations.newBuilder()
                .addAffectedJourneyPatterns(pattern("JP", trip("T", "1001", "12:00:00")))
                .addStopCancellations(closedStop("A", epoch(1, 11), epoch(1, 13), "JP")).build());

        assertThrows(IllegalStateException.class,
                () -> processor.applyStopCancellations(tripUpdate("1001", "12:00:00", "A", "B", "A")));
    }

    @Test
    public void cancellationWithUnknownJourneyPatternIsRejected() {
        // Current limitation: one cancellation pointing to a journey pattern that is not in the message fails it all
        assertThrows(NullPointerException.class,
                () -> processor.updateStopCancellations(InternalMessages.StopCancellations.newBuilder()
                        .addStopCancellations(closedStop("A", epoch(1, 11), epoch(1, 13), "missing")).build()));
    }
}
