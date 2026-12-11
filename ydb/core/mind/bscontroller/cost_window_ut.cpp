#include "cost_window.h"

#include <ydb/core/protos/blobstorage.pb.h>
#include <library/cpp/testing/unittest/registar.h>

#include <limits>

namespace NKikimr::NBsController {
    namespace {

        using TReading = NKikimrBlobStorage::TVDiskConsumptionSample;

        const TBoxStoragePoolId Pool{1, 1};
        const TBoxStoragePoolId Destination{1, 2};
        const TVSlotId Primary{1, 2, 3};
        const TVSlotId Donor{1, 2, 4};

        TReading Reading(ui64 value, ui64 incarnation = 1) {
            TReading reading;
            reading.SetTrackerIncarnation(incarnation);
            reading.SetModeledCostNs(value);
            reading.SetFairShareNs(value);
            reading.SetFairShareRemainder(0);
            reading.SetBurstLowerNs(value);
            reading.SetBurstUpperNs(value);
            return reading;
        }

        struct TFixture {
            TStoragePoolCostWindow Window;
            ui64 Round = 0;

            TFixture() {
                Window.SetWindow(TDuration::Seconds(40));
                Window.SetPool(Pool, {Primary}, TMonotonic::Zero());
            }

            void Open(ui64 seconds) {
                Window.OpenRound(++Round, TMonotonic::Seconds(seconds));
            }

            void Reply(ui64 seconds, TReading reading, const TVSlotId& slotId = Primary) {
                reading.SetRound(Round);
                Window.AddSample(slotId, TMonotonic::Seconds(seconds), reading);
            }

            void Check(std::optional<ui64> charged, std::optional<ui64> red, std::optional<ui64> available,
                    TBoxStoragePoolId poolId = Pool) const {
                const TStoragePoolCostWindow::TBounds bounds = Window.GetBounds(poolId);
                UNIT_ASSERT_VALUES_EQUAL(bounds.ChargedNs, charged);
                UNIT_ASSERT_VALUES_EQUAL(bounds.BurstRedNs, red);
                UNIT_ASSERT_VALUES_EQUAL(bounds.AvailableNs, available);
            }
        };

    } // anonymous namespace

    Y_UNIT_TEST_SUITE(StoragePoolCostWindow) {

        Y_UNIT_TEST(BoundsAgainstTwoVDiskEventTrace) {
            constexpr ui64 nsPerSecond = 1'000'000'000;
            constexpr ui64 fairShareRate = nsPerSecond / 4;
            constexpr ui64 charge = 123;
            TFixture fixture;
            fixture.Window.SetPool(Pool, {Primary, Donor}, TMonotonic::Zero());

            // Each disk is red for the first five seconds of every ten, and charged at every
            // ten-second boundary. The request starts on the boundary and its reply follows one second later.
            for (ui64 opened = 0; opened <= 100; opened += 10) {
                fixture.Open(opened);
                const ui64 sampled = opened + 1;
                TReading reading = Reading((sampled / 10) * charge);
                reading.SetFairShareNs(sampled * fairShareRate);
                const ui64 redNs = (5 * (sampled / 10) + 1) * nsPerSecond;
                reading.SetBurstLowerNs(redNs);
                reading.SetBurstUpperNs(redNs);
                fixture.Reply(sampled, reading);
                fixture.Reply(sampled, reading, Donor);
                if (opened >= 50) {
                    // In (opened - 40, opened] there are four charges and 20 red seconds per disk.
                    // The outer brackets include a fifth charge and another five red seconds per disk.
                    // The inner samples cover 30 of the 40 seconds of fair share on each disk.
                    fixture.Check(2 * 5 * charge, 2 * 25 * nsPerSecond, 2 * 30 * fairShareRate);
                }
            }
        }

        Y_UNIT_TEST(OuterAndInteriorBrackets) {
            TFixture fixture;
            fixture.Open(8);
            TReading early = Reading(100);
            early.SetBurstLowerNs(15);
            early.SetBurstUpperNs(20);
            fixture.Reply(9, early);

            fixture.Open(10);
            TReading firstInterior = Reading(130);
            firstInterior.SetBurstLowerNs(20);
            firstInterior.SetBurstUpperNs(25);
            firstInterior.SetFairShareNs(1'000);
            firstInterior.SetFairShareRemainder(750'000);
            fixture.Reply(11, firstInterior);

            fixture.Open(40);
            TReading lastInterior = Reading(190);
            lastInterior.SetBurstLowerNs(80);
            lastInterior.SetBurstUpperNs(85);
            lastInterior.SetFairShareNs(1'334);
            lastInterior.SetFairShareRemainder(83'333);
            fixture.Reply(41, lastInterior);

            fixture.Open(50);
            // Both reports lie inside [10, 50]. Subtracting the whole endpoints alone would produce 334.
            fixture.Check(std::nullopt, std::nullopt, 333);
            TReading late = Reading(204);
            late.SetBurstLowerNs(90);
            late.SetBurstUpperNs(101);
            late.SetFairShareNs(1'400);
            fixture.Reply(51, late);
            // Includes charges incurred before the start and after the end inside the outer brackets.
            fixture.Check(104, 86, 333);

            fixture.Open(60);
            fixture.Check(std::nullopt, std::nullopt, 65);
            fixture.Open(90);
            fixture.Check(std::nullopt, std::nullopt, std::nullopt);
        }

        Y_UNIT_TEST(MissingInitialCoverageAndRoundReplay) {
            TFixture fixture;
            fixture.Open(9);
            fixture.Reply(11, Reading(10)); // straddles the start at 10
            fixture.Open(20);
            fixture.Reply(20, Reading(20));
            fixture.Open(40);
            fixture.Reply(40, Reading(40));
            fixture.Open(50);
            fixture.Reply(51, Reading(50));
            fixture.Check(std::nullopt, std::nullopt, 20);

            fixture.Open(60);
            TReading replay = Reading(99'999);
            replay.SetRound(fixture.Round - 1);
            fixture.Window.AddSample(Primary, TMonotonic::Seconds(61), replay);
            fixture.Reply(59, Reading(99'999)); // receive precedes request
            fixture.Check(std::nullopt, std::nullopt, 30);
            fixture.Reply(61, Reading(60));
            fixture.Reply(62, Reading(99'999)); // duplicate for this slot and round
            fixture.Check(40, 40, 30);
        }

        Y_UNIT_TEST(ReconnectAfterOutage) {
            TFixture fixture;
            fixture.Open(0);
            fixture.Reply(0, Reading(10));
            fixture.Open(10);
            fixture.Reply(11, Reading(20));
            fixture.Open(40);
            fixture.Reply(41, Reading(50));
            fixture.Check(40, 40, 10);

            // Same tracker, but its cumulative increase includes work long before the window.
            fixture.Open(1'000);
            fixture.Reply(1'001, Reading(1'000'000));
            fixture.Check(std::nullopt, std::nullopt, std::nullopt);
            fixture.Open(1'010);
            fixture.Reply(1'011, Reading(1'000'010));
            fixture.Open(1'020);
            fixture.Reply(1'021, Reading(1'000'020));
            fixture.Check(std::nullopt, std::nullopt, 10);
            fixture.Open(1'040);
            fixture.Reply(1'041, Reading(1'000'040));
            fixture.Check(std::nullopt, std::nullopt, 20);
            fixture.Open(1'050);
            fixture.Reply(1'051, Reading(1'000'050));
            fixture.Check(50, 50, 30);
        }

        Y_UNIT_TEST(BaselineBeforeStraddlingRound) {
            TFixture fixture;
            fixture.Window.SetWindow(TDuration::Seconds(45));
            fixture.Open(40);
            fixture.Reply(49, Reading(40));
            fixture.Open(50);
            fixture.Reply(59, Reading(50)); // straddles the start at 55
            fixture.Open(60);
            fixture.Open(100);
            fixture.Reply(101, Reading(100));
            fixture.Check(60, 60, std::nullopt);
            // Configuration can change before publishing an already sampled round.
            fixture.Window.SetWindow(TDuration::Seconds(40));
            fixture.Check(50, 50, std::nullopt);
        }

        Y_UNIT_TEST(LateRepliesKeepBaselineAcrossFifteenSecondRounds) {
            TFixture fixture;
            fixture.Window.SetWindow(TDuration::Seconds(51));
            for (ui64 opened = 0; opened <= 75; opened += 15) {
                fixture.Open(opened);
                TReading reading = Reading(opened);
                reading.SetRound(fixture.Round);
                fixture.Window.AddSample(Primary, TMonotonic::Seconds(opened) + TDuration::MilliSeconds(9'500), reading);
            }
            // The round opened at 15 replies at 24.5, straddling the start at 24.
            // The round opened at 0 is the latest usable baseline.
            fixture.Check(75, 75, 30);
        }

        Y_UNIT_TEST(ConfigurationClampsDurationAndMinimumHasTwoInteriorSamples) {
            TFixture fixture;
            fixture.Window.SetWindow(TDuration::Days(1));
            UNIT_ASSERT_VALUES_EQUAL(fixture.Window.GetWindow(), TDuration::Minutes(10));
            fixture.Window.SetWindow(TDuration::Zero());
            UNIT_ASSERT_VALUES_EQUAL(fixture.Window.GetWindow(), TDuration::Minutes(5));
            fixture.Window.SetWindow(TDuration::Seconds(5));
            UNIT_ASSERT_VALUES_EQUAL(fixture.Window.GetWindow(), TDuration::Seconds(40));
            for (ui64 opened = 0; opened <= 60; opened += 15) {
                fixture.Open(opened);
                fixture.Reply(opened + 3, Reading(opened));
            }
            // The reply at 18 is the latest baseline before the window starts at 20.
            fixture.Check(45, 45, 15);
        }

        Y_UNIT_TEST(WallClockStepsBetweenRoundsDoNotDefineCoverage) {
            struct TCharge {
                ui64 MonotonicSeconds;
                ui64 UtcSeconds;
                ui64 CostNs;
                ui64 RedNs;
            };
            // UTC jumps forward at 282 and back at 288. It rewinds at 572
            // and returns at 578. All round labels still match their monotonic ticks.
            constexpr TCharge charges[] = {
                {285, 345, 123, 2'000'000'000},
                {305, 305, 7, 0},
                {575, 275, 11, 1'000'000'000},
            };
            constexpr ui64 end = 600;
            constexpr ui64 duration = 300;
            constexpr ui64 fairShareRate = 250'000'000;
            TFixture fixture;
            fixture.Window.SetWindow(TDuration::Seconds(duration));
            for (ui64 opened = 270; opened <= end; opened += 10) {
                fixture.Open(opened);
                const ui64 sampled = opened + 1;
                ui64 chargedNs = 0;
                ui64 redNs = 0;
                for (const TCharge& charge : charges) {
                    if (charge.MonotonicSeconds < sampled) {
                        chargedNs += charge.CostNs;
                        redNs += charge.RedNs;
                    }
                }
                TReading reading = Reading(chargedNs);
                reading.SetFairShareNs(sampled * fairShareRate);
                reading.SetBurstLowerNs(redNs);
                reading.SetBurstUpperNs(redNs);
                fixture.Reply(sampled, reading);
            }

            ui64 utcChargedNs = 0;
            ui64 elapsedChargedNs = 0;
            for (const TCharge& charge : charges) {
                if (end - duration < charge.UtcSeconds && charge.UtcSeconds <= end) {
                    utcChargedNs += charge.CostNs;
                }
                if (end - duration < charge.MonotonicSeconds && charge.MonotonicSeconds <= end) {
                    elapsedChargedNs += charge.CostNs;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(utcChargedNs, 130);
            UNIT_ASSERT_VALUES_EQUAL(elapsedChargedNs, 18);
            fixture.Check(elapsedChargedNs, 1'000'000'000, 290 * fairShareRate);
        }

        Y_UNIT_TEST(NoBoundsUntilElapsedWindowExists) {
            TFixture fixture;
            fixture.Window.SetPool(Destination, {}, TMonotonic::Zero());
            fixture.Open(39);
            fixture.Check(std::nullopt, std::nullopt, std::nullopt, Destination);
            fixture.Open(40);
            fixture.Check(0, 0, 0, Destination);
        }

        Y_UNIT_TEST(IncarnationChange) {
            TFixture fixture;
            fixture.Open(0);
            fixture.Reply(0, Reading(100));
            fixture.Open(10);
            fixture.Reply(10, Reading(110));
            fixture.Open(20);
            fixture.Reply(20, Reading(120));
            fixture.Open(30);
            fixture.Reply(30, Reading(1'000, 2));
            fixture.Open(40);
            fixture.Reply(41, Reading(1'001, 2));
            fixture.Check(std::nullopt, std::nullopt, 20); // old interior pair remains valid
            fixture.Open(60);
            fixture.Reply(61, Reading(1'003, 2));
            fixture.Check(std::nullopt, std::nullopt, 1);
            fixture.Open(70);
            fixture.Reply(71, Reading(1'006, 2));
            fixture.Check(6, 6, 3);
        }

        Y_UNIT_TEST(DonorMoveBackBetweenRounds) {
            TFixture fixture;
            fixture.Window.SetPool(Pool, {Primary, Donor}, TMonotonic::Zero());
            fixture.Window.SetPool(Destination, {}, TMonotonic::Zero());
            fixture.Open(0);
            fixture.Reply(0, Reading(10));
            fixture.Reply(0, Reading(20), Donor);
            fixture.Open(20);
            fixture.Reply(20, Reading(30));
            fixture.Reply(20, Reading(25), Donor);
            fixture.Open(40);
            fixture.Reply(41, Reading(50));
            fixture.Check(std::nullopt, std::nullopt, 25);
            fixture.Reply(41, Reading(30), Donor);
            fixture.Check(50, 50, 25);
            fixture.Check(0, 0, 0, Destination);

            fixture.Open(50);
            const TMonotonic commit = TMonotonic::Seconds(50);
            // Install the gaining pool first in both transactions.
            fixture.Window.SetPool(Destination, {Donor}, commit);
            fixture.Window.SetPool(Pool, {Primary}, commit);
            fixture.Window.SetPool(Pool, {Primary, Donor}, commit);
            fixture.Window.SetPool(Destination, {}, commit);
            fixture.Reply(50, Reading(100)); // both requests predate the commits at the same clock tick
            fixture.Reply(50, Reading(100), Donor);
            fixture.Check(std::nullopt, std::nullopt, std::nullopt);
            fixture.Check(std::nullopt, std::nullopt, std::nullopt, Destination);

            fixture.Open(60);
            fixture.Reply(60, Reading(120));
            fixture.Reply(60, Reading(130), Donor);
            fixture.Open(90);
            fixture.Window.SetPool(Pool, {Primary, Donor}, TMonotonic::Seconds(90)); // idempotent
            fixture.Reply(91, Reading(125));
            fixture.Reply(91, Reading(132), Donor);
            fixture.Check(std::nullopt, std::nullopt, std::nullopt);
            fixture.Check(0, 0, 0, Destination);
            fixture.Open(100);
            fixture.Reply(101, Reading(140));
            fixture.Reply(101, Reading(140), Donor);
            fixture.Check(30, 30, 7);
        }

        Y_UNIT_TEST(EmptyPoolAndControllerRestart) {
            TStoragePoolCostWindow window;
            window.SetPool(Pool, {}, TMonotonic::Seconds(10));
            window.OpenRound(1, TMonotonic::Seconds(10));
            window.OpenRound(2, TMonotonic::Seconds(309));
            UNIT_ASSERT(!window.GetBounds(Pool).ChargedNs);
            window.OpenRound(3, TMonotonic::Seconds(310));
            UNIT_ASSERT_VALUES_EQUAL(*window.GetBounds(Pool).ChargedNs, 0);
            window.RemovePool(Pool);
            UNIT_ASSERT(!window.GetBounds(Pool).ChargedNs);

            TStoragePoolCostWindow restored;
            restored.SetPool(Pool, {Primary}, TMonotonic::Seconds(400));
            restored.OpenRound(1, TMonotonic::Seconds(700));
            TReading replay = Reading(100);
            replay.SetRound(1);
            restored.AddSample(Primary, TMonotonic::Seconds(701), replay);
            const TStoragePoolCostWindow::TBounds bounds = restored.GetBounds(Pool);
            UNIT_ASSERT(!bounds.ChargedNs && !bounds.BurstRedNs && !bounds.AvailableNs);
        }

        Y_UNIT_TEST(CheckedSlotDeltasAndFieldValidity) {
            TFixture fixture;
            fixture.Open(0);
            fixture.Reply(0, Reading(100));
            fixture.Open(20);
            TReading malformed = Reading(110);
            malformed.SetFairShareRemainder(1'000'000);
            fixture.Reply(20, malformed);
            fixture.Open(40);
            TReading late = Reading(99);
            late.SetBurstLowerNs(100);
            late.SetBurstUpperNs(105);
            fixture.Reply(41, late);
            fixture.Check(std::nullopt, 5, std::nullopt);
        }

        Y_UNIT_TEST(CheckedPoolSums) {
            TFixture fixture;
            fixture.Window.SetPool(Pool, {Primary, Donor}, TMonotonic::Zero());
            fixture.Open(0);
            fixture.Reply(0, Reading(0));
            fixture.Reply(0, Reading(0), Donor);
            fixture.Open(20);
            const ui64 largest = std::numeric_limits<ui64>::max();
            TReading primary = Reading(largest);
            primary.SetModeledCostNs(10);
            TReading donor = Reading(1);
            fixture.Reply(20, primary);
            fixture.Reply(20, donor, Donor);
            fixture.Open(40);
            fixture.Reply(41, primary);
            fixture.Reply(41, donor, Donor);
            fixture.Check(11, std::nullopt, std::nullopt);

            fixture.Open(50);
            primary.SetModeledCostNs(largest);
            primary.ClearBurstLowerNs();
            primary.ClearBurstUpperNs();
            fixture.Reply(51, primary);
            fixture.Reply(51, donor, Donor);
            fixture.Check(std::nullopt, std::nullopt, 0);
        }
    }

} // namespace NKikimr::NBsController
