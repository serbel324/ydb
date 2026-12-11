#include "blobstorage_cost_tracker.h"
#include "vdisk_context.h"

#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/time_provider/time_provider.h>

#include <limits>

namespace NKikimr {
namespace {

struct TTestClock final : ITimeProvider {
    TInstant Time;

    TInstant Now() override {
        return Time;
    }
};

void UpdatePDiskParametersAt(TBsCostTracker& tracker, ui32 owners, ui32 slots, TMonotonic now) {
    struct TFixedClock final : IMonotonicTimeProvider {
        explicit TFixedClock(TMonotonic time)
            : Time(time)
        {}

        TMonotonic Now() override {
            return Time;
        }

        const TMonotonic Time;
    };
    TFixedClock clock(now);
    tracker.UpdatePDiskParameters(owners, slots, clock);
}

} // namespace

Y_UNIT_TEST_SUITE(TBlobStorageCostTrackerTest) {
    Y_UNIT_TEST(PublishesBurstDurationsAcrossIdlePolls) {
        const TIntrusivePtr<TTestClock> clock = MakeIntrusive<TTestClock>();
        clock->Time = TInstant::Seconds(10);
        TCostMetricsParameters parameters;
        parameters.TimeProvider = clock;
        const TIntrusivePtr<NMonitoring::TDynamicCounters> counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TBsCostTracker tracker(TBlobStorageGroupType::ErasureNone, NPDisk::DEVICE_TYPE_ROT, counters, parameters);
        const TIntrusivePtr<NMonitoring::TDynamicCounters> group = counters->FindSubgroup("subsystem", "advancedCost");
        const NMonitoring::TDynamicCounters::TCounterPtr green = group->FindCounter("BurstDetector_greenMs");
        const NMonitoring::TDynamicCounters::TCounterPtr red = group->FindCounter("BurstDetector_redMs");
        UNIT_ASSERT(green && green->ForDerivative());
        UNIT_ASSERT(red && red->ForDerivative());
        UNIT_ASSERT(!group->FindCounter("BurstDetector_state"));
        UNIT_ASSERT(!group->FindCounter("BurstDetector_count"));

        UpdatePDiskParametersAt(tracker, 2, 4, TMonotonic::Zero());
        tracker.CountRequest(350'000'000); // 200 ms maximum debt at a refill rate of 500 ms/s
        clock->Time = TInstant::Seconds(12);
        tracker.PublishBurstCounters();
        UNIT_ASSERT_VALUES_EQUAL(green->Val(), 1600);
        UNIT_ASSERT_VALUES_EQUAL(red->Val(), 400);

        clock->Time = TInstant::Seconds(13);
        tracker.PublishBurstCounters();
        tracker.PublishBurstCounters();
        UNIT_ASSERT_VALUES_EQUAL(green->Val(), 2600);
        UNIT_ASSERT_VALUES_EQUAL(red->Val(), 400);

        parameters.BurstThresholdNs = 25'000'000;
        tracker.CountRequest(10'000'000'000);
        clock->Time = TInstant::Seconds(14);
        tracker.PublishBurstCounters();
        // The first charge under the new capacity can create only 50 ms of debt.
        UNIT_ASSERT_VALUES_EQUAL(green->Val(), 3500);
        UNIT_ASSERT_VALUES_EQUAL(red->Val(), 500);
    }

    Y_UNIT_TEST(ContextRegistersOnlyAdvancedCost) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto info = MakeIntrusive<TBlobStorageGroupInfo>(TBlobStorageGroupType::ErasureNone);
        auto context = MakeIntrusive<TVDiskContext>(TActorId(), info->PickTopology(), counters,
            TVDiskID(0, 1, 0, 0, 0), nullptr, NPDisk::DEVICE_TYPE_ROT);
        context->CostTracker = std::make_unique<TBsCostTracker>(info->Type, NPDisk::DEVICE_TYPE_ROT,
            counters, TCostMetricsParameters{});

        NPDisk::TEvChunkRead read(1, 1, 1, 0, 4096, 0, nullptr);
        const ui64 cost = context->CostTracker->GetCost(read);
        UNIT_ASSERT_GT(cost, 0);
        context->CountDefragCost(read);
        context->CountScrubCost(read);
        context->CountCompactionCost(read);
        UpdatePDiskParametersAt(*context->CostTracker, 2, 4, TMonotonic::Zero());

        UNIT_ASSERT(!counters->FindSubgroup("subsystem", "cost"));
        auto advancedCost = counters->FindSubgroup("subsystem", "advancedCost");
        UNIT_ASSERT(advancedCost);
        auto readCounters = advancedCost->FindSubgroup("operation", "read");
        UNIT_ASSERT(readCounters);
        for (const TString& name : {"DefragDiskCost", "ScrubDiskCost", "CompactionDiskCost"}) {
            UNIT_ASSERT_VALUES_EQUAL(readCounters->FindCounter(name)->Val(), cost);
        }
        UNIT_ASSERT_GT(advancedCost->FindCounter("DiskTimeAvailableCtr")->Val(), 0);
        UNIT_ASSERT_GT(advancedCost->FindCounter("DiskTimeFairShareNs")->Val(), 0);
        const TBsCostTracker::TConsumptionSample sample = context->CostTracker->SampleConsumption(TMonotonic::Zero());
        UNIT_ASSERT_VALUES_EQUAL(sample.ModeledCostNs.value(), 3 * cost);
    }

    Y_UNIT_TEST(FullRequestCostAndFairShareUseIndependentDenominators) {
        const TIntrusivePtr<NMonitoring::TDynamicCounters> counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TBsCostTracker tracker(TBlobStorageGroupType::ErasureNone, NPDisk::DEVICE_TYPE_ROT, counters, {});
        const TIntrusivePtr<NMonitoring::TDynamicCounters> group = counters->FindSubgroup("subsystem", "advancedCost");
        UpdatePDiskParametersAt(tracker, 2, 0, TMonotonic::Zero());
        UNIT_ASSERT(!tracker.SampleConsumption(TMonotonic::Seconds(10)).FairShareNs);
        UpdatePDiskParametersAt(tracker, 2, 4, TMonotonic::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(tracker.SampleConsumption(TMonotonic::Seconds(10)).FairShareNs.value(), 0);
        tracker.CountUserCost<TEvBlobStorage::TEvVGet>(9'000'000'000);
        tracker.CountInternalCost<TEvBlobStorage::TEvVPut>(8'000'000'000);
        tracker.CountRequest(7'000'000'000);
        UNIT_ASSERT_VALUES_EQUAL(group->FindCounter("DiskTimeAvailableCtr")->Val(), 500'000'000);
        UNIT_ASSERT_VALUES_EQUAL(group->FindCounter("DiskTimeFairShareNs")->Val(), 250'000'000);
        TBsCostTracker::TConsumptionSample sample = tracker.SampleConsumption(TMonotonic::Seconds(290));
        UNIT_ASSERT_VALUES_EQUAL(sample.ModeledCostNs.value(), 24'000'000'000);
        UNIT_ASSERT_VALUES_EQUAL(sample.FairShareNs.value(), 70'000'000'000);
        UNIT_ASSERT_VALUES_EQUAL(sample.FairShareRemainder, 0);

        UpdatePDiskParametersAt(tracker, 1, 4, TMonotonic::Seconds(290));
        UNIT_ASSERT_VALUES_EQUAL(group->FindCounter("DiskTimeAvailableCtr")->Val(), 1'000'000'000);
        UNIT_ASSERT_VALUES_EQUAL(group->FindCounter("DiskTimeFairShareNs")->Val(), 250'000'000);
        UpdatePDiskParametersAt(tracker, 1, 8, TMonotonic::Seconds(300));
        UNIT_ASSERT_VALUES_EQUAL(group->FindCounter("DiskTimeAvailableCtr")->Val(), 1'000'000'000);
        UNIT_ASSERT_VALUES_EQUAL(group->FindCounter("DiskTimeFairShareNs")->Val(), 125'000'000);
        UpdatePDiskParametersAt(tracker, 1, 0, TMonotonic::Seconds(305));
        UNIT_ASSERT_VALUES_EQUAL(group->FindCounter("DiskTimeFairShareNs")->Val(), 125'000'000);
        sample = tracker.SampleConsumption(TMonotonic::Seconds(310));
        // The last 20 seconds contribute 10 s at 250 ms/s and 10 s at 125 ms/s.
        UNIT_ASSERT_VALUES_EQUAL(sample.FairShareNs.value(), 73'750'000'000);
    }

    Y_UNIT_TEST(FairShareRetainsTheFractionAcrossSamplesAndRateChanges) {
        const TIntrusivePtr<NMonitoring::TDynamicCounters> counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TBsCostTracker tracker(TBlobStorageGroupType::ErasureNone, NPDisk::DEVICE_TYPE_ROT, counters, {});
        UpdatePDiskParametersAt(tracker, 2, 3, TMonotonic::Zero());
        const TBsCostTracker::TConsumptionSample begin = tracker.SampleConsumption(TMonotonic::MicroSeconds(3));
        const TBsCostTracker::TConsumptionSample end = tracker.SampleConsumption(TMonotonic::MicroSeconds(4));
        UNIT_ASSERT_VALUES_EQUAL(begin.FairShareNs.value(), 999);
        UNIT_ASSERT_VALUES_EQUAL(begin.FairShareRemainder, 999'999);
        UNIT_ASSERT_VALUES_EQUAL(end.FairShareNs.value(), 1'333);
        UNIT_ASSERT_VALUES_EQUAL(end.FairShareRemainder, 333'332);
        const ui64 intervalMillionths = (*end.FairShareNs - *begin.FairShareNs) * 1'000'000
            + end.FairShareRemainder - begin.FairShareRemainder;
        UNIT_ASSERT_VALUES_EQUAL(intervalMillionths / 1'000'000, 333);

        UpdatePDiskParametersAt(tracker, 1, 4, TMonotonic::MicroSeconds(5));
        const TBsCostTracker::TConsumptionSample changed = tracker.SampleConsumption(TMonotonic::MicroSeconds(7));
        UNIT_ASSERT_VALUES_EQUAL(changed.FairShareNs.value(), 2'166);
        UNIT_ASSERT_VALUES_EQUAL(changed.FairShareRemainder, 666'665);
    }

    Y_UNIT_TEST(FairShareBoundsDelayedGaugePublicationInBothDirections) {
        struct TPublicationClock final : IMonotonicTimeProvider {
            TMonotonic Now() override {
                if (Reads++ == 0) {
                    UNIT_ASSERT_VALUES_EQUAL(Gauge->Val(), OldRate);
                    return Before;
                }
                UNIT_ASSERT_VALUES_EQUAL(Gauge->Val(), NewRate);
                return After;
            }

            NMonitoring::TDynamicCounters::TCounterPtr Gauge;
            i64 OldRate;
            i64 NewRate;
            TMonotonic Before;
            TMonotonic After;
            ui32 Reads = 0;
        };
        const TIntrusivePtr<NMonitoring::TDynamicCounters> counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TBsCostTracker tracker(TBlobStorageGroupType::ErasureNone, NPDisk::DEVICE_TYPE_ROT, counters, {});
        constexpr i64 lowRate = 250'000'000;
        constexpr i64 highRate = 1'000'000'000;
        const TIntrusivePtr<NMonitoring::TDynamicCounters> group = counters->FindSubgroup("subsystem", "advancedCost");
        UpdatePDiskParametersAt(tracker, 1, 4, TMonotonic::Zero());
        TPublicationClock increase;
        increase.Gauge = group->FindCounter("DiskTimeFairShareNs");
        increase.OldRate = lowRate;
        increase.NewRate = highRate;
        increase.Before = TMonotonic::Seconds(10);
        increase.After = TMonotonic::Seconds(30);
        tracker.UpdatePDiskParameters(1, 1, increase);
        UNIT_ASSERT_VALUES_EQUAL(increase.Reads, 2);
        const TBsCostTracker::TConsumptionSample up = tracker.SampleConsumption(TMonotonic::Seconds(35));
        UNIT_ASSERT_VALUES_EQUAL(up.FairShareNs.value(), 30 * lowRate + 5 * highRate);

        TPublicationClock decrease;
        decrease.Gauge = increase.Gauge;
        decrease.OldRate = highRate;
        decrease.NewRate = lowRate;
        decrease.Before = TMonotonic::Seconds(40);
        decrease.After = TMonotonic::Seconds(60);
        tracker.UpdatePDiskParameters(1, 4, decrease);
        UNIT_ASSERT_VALUES_EQUAL(decrease.Reads, 2);
        const TBsCostTracker::TConsumptionSample end = tracker.SampleConsumption(TMonotonic::Seconds(70));
        // The least budget allowed by the gauge observations has the increase at 30
        // and the decrease at 40. An actual publication anywhere in either bracket adds budget.
        UNIT_ASSERT_VALUES_EQUAL(end.FairShareNs.value(), 60 * lowRate + 10 * highRate);
    }

    Y_UNIT_TEST(LocalPDiskPollsPreserveBurstBoundsAcrossAnExportGap) {
        const TIntrusivePtr<TTestClock> clock = MakeIntrusive<TTestClock>();
        TCostMetricsParameters parameters;
        parameters.TimeProvider = clock;
        const TIntrusivePtr<NMonitoring::TDynamicCounters> counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TBsCostTracker tracker(TBlobStorageGroupType::ErasureNone, NPDisk::DEVICE_TYPE_ROT, counters, parameters);
        UpdatePDiskParametersAt(tracker, 2, 4, TMonotonic::Zero());
        tracker.CountRequest(350'000'000);
        // A series of local polls spans an entire wrap of the compact timestamp.
        for (ui64 minute = 20; minute <= 80; minute += 20) {
            clock->Time = TInstant::Minutes(minute);
            UpdatePDiskParametersAt(tracker, 2, 4, TMonotonic::Minutes(minute));
        }
        const TBsCostTracker::TConsumptionSample sample = tracker.SampleConsumption(TMonotonic::Minutes(80));
        UNIT_ASSERT(sample.Burst);
        UNIT_ASSERT_VALUES_EQUAL(sample.Burst->LowerNs, 400'000'000);
        UNIT_ASSERT_VALUES_EQUAL(sample.Burst->UpperNs, 400'000'000);
    }

    Y_UNIT_TEST(OverflowInvalidatesOnlyTheAffectedTotal) {
        const TIntrusivePtr<NMonitoring::TDynamicCounters> counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TBsCostTracker tracker(TBlobStorageGroupType::ErasureNone, NPDisk::DEVICE_TYPE_ROT, counters, {});
        UpdatePDiskParametersAt(tracker, 1, 1, TMonotonic::Zero());
        tracker.CountRequest(std::numeric_limits<ui64>::max());
        UNIT_ASSERT_VALUES_EQUAL(tracker.SampleConsumption(TMonotonic::Seconds(1)).ModeledCostNs.value(),
            std::numeric_limits<ui64>::max());
        tracker.CountRequest(1);
        const TBsCostTracker::TConsumptionSample afterWrap = tracker.SampleConsumption(TMonotonic::Seconds(2));
        UNIT_ASSERT(!afterWrap.ModeledCostNs);
        UNIT_ASSERT_VALUES_EQUAL(afterWrap.FairShareNs.value(), 2'000'000'000);
        const TBsCostTracker::TConsumptionSample afterLongGap = tracker.SampleConsumption(TMonotonic::Max());
        UNIT_ASSERT(!afterLongGap.FairShareNs);
        UNIT_ASSERT(afterLongGap.Burst);
    }

    Y_UNIT_TEST(DiskCostOperationLabels) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TBsCostTracker tracker(TBlobStorageGroupType::ErasureNone, NPDisk::DEVICE_TYPE_ROT, counters, {});

        tracker.CountUserCost<TEvBlobStorage::TEvVGet>(11);
        tracker.CountInternalCost<TEvBlobStorage::TEvVPut>(17);

        auto advancedCost = counters->FindSubgroup("subsystem", "advancedCost");
        UNIT_ASSERT(advancedCost);

        auto read = advancedCost->FindSubgroup("operation", "read");
        auto write = advancedCost->FindSubgroup("operation", "write");
        UNIT_ASSERT(read);
        UNIT_ASSERT(write);

        UNIT_ASSERT_VALUES_EQUAL(read->FindCounter("UserDiskCost")->Val(), 11);
        UNIT_ASSERT_VALUES_EQUAL(read->FindCounter("InternalDiskCost")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(write->FindCounter("UserDiskCost")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(write->FindCounter("InternalDiskCost")->Val(), 17);

        for (const TStringBuf name : {
                "UserDiskCost",
                "CompactionDiskCost",
                "ScrubDiskCost",
                "DefragDiskCost",
                "InternalDiskCost",
            })
        {
            UNIT_ASSERT_C(read->FindCounter(TString(name)), name);
            if (name != "DefragDiskCost") {
                UNIT_ASSERT_C(write->FindCounter(TString(name)), name);
            }
            UNIT_ASSERT_C(!advancedCost->FindCounter(TString(name)), name);
        }
        // Defrag only reads, so its write-side counter is never registered.
        UNIT_ASSERT(!write->FindCounter("DefragDiskCost"));

        UNIT_ASSERT(advancedCost->FindCounter("DiskTimeAvailableCtr"));
        UNIT_ASSERT(advancedCost->FindCounter("DiskTimeFairShareNs"));
    }
}

} // NKikimr
