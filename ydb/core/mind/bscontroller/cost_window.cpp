#include "cost_window.h"

#include <ydb/core/protos/blobstorage.pb.h>

#include <library/cpp/time_provider/monotonic_provider.h>
#include <library/cpp/time_provider/time_provider.h>

#include <algorithm>
#include <limits>

namespace NKikimr::NBsController {
    namespace {

        // A 10-second round can open one 5-second system-view tick late. Allow two
        // such gaps at the window start and one 10-second reply deadline.
        constexpr TDuration HistoryPadding = TDuration::Seconds(40);
        constexpr TDuration ClockPrecision = TDuration::MicroSeconds(1);

        ui64 MaxSamples(TDuration window) {
            return (window + HistoryPadding).MicroSeconds() /
                TStoragePoolCostWindow::RoundInterval.MicroSeconds() + 1;
        }

        void AddBound(std::optional<ui64>& total, const std::optional<ui64>& term) {
            if (!total || !term || *term > std::numeric_limits<ui64>::max() - *total) {
                total.reset();
            } else {
                *total += *term;
            }
        }

    } // anonymous namespace

    void TStoragePoolCostWindow::SetWindow(TDuration window) {
        if (window) {
            window = std::clamp(window, MinWindow, MaxWindow);
        } else {
            window = DefaultWindow;
        }
        if (Window == window) {
            return;
        }
        Window = window;
        UpdateWindowStart();
        for (auto& [slotId, slot] : Slots) {
            TrimHistory(slot);
        }
    }

    TDuration TStoragePoolCostWindow::GetWindow() const {
        return Window;
    }

    void TStoragePoolCostWindow::SetPool(TBoxStoragePoolId poolId, const std::set<TVSlotId>& slots, TMonotonic now) {
        const auto it = Pools.find(poolId);
        if (it != Pools.end() && it->second.Slots == slots) {
            return;
        }
        RemovePool(poolId);
        Pools.emplace(poolId, TPool{now, slots});
        for (const TVSlotId& slotId : slots) {
            // A request already in flight could have sampled the previous membership epoch.
            Slots.insert_or_assign(slotId, TSlot{poolId, Round, {}});
        }
    }

    void TStoragePoolCostWindow::RemovePool(TBoxStoragePoolId poolId) {
        const auto it = Pools.find(poolId);
        if (it != Pools.end()) {
            for (const TVSlotId& slotId : it->second.Slots) {
                const auto slot = Slots.find(slotId);
                // A move can install the destination membership before updating the source.
                if (slot != Slots.end() && slot->second.PoolId == poolId) {
                    Slots.erase(slot);
                }
            }
            Pools.erase(it);
        }
    }

    TStoragePoolCostWindow::TWindowEnd TStoragePoolCostWindow::ReadWindowEnd(
            NMonotonic::IMonotonicTimeProvider& monotonic, ITimeProvider& utc) {
        const TMonotonic earliest = monotonic.Now();
        const TInstant label = utc.Now();
        return {earliest, monotonic.Now(), label};
    }

    std::optional<TStoragePoolCostWindow::TMonotonicBracket> TStoragePoolCostWindow::ContinueClock(TWindowEnd next) const {
        if (!Round || next.Latest < next.Earliest || next.Earliest < End.Latest || next.Utc < End.Utc) {
            return std::nullopt;
        }
        // Carry the clock correspondence across the epoch. A delayed read can
        // admit many offsets without invalidating the tighter earlier observations.
        const TDuration elapsed = next.Utc - End.Utc;
        const TMonotonic earliest = std::max(ContinuousClockBracket.Earliest + elapsed, next.Earliest - ClockPrecision);
        const TMonotonic latest = std::min(ContinuousClockBracket.Latest + elapsed, next.Latest + ClockPrecision);
        if (earliest > latest) {
            return std::nullopt;
        }
        return TMonotonicBracket{earliest, latest};
    }

    bool TStoragePoolCostWindow::IsClockContinuousThrough(TWindowEnd next) const {
        return ContinueClock(next).has_value();
    }

    void TStoragePoolCostWindow::OpenRound(ui64 round, TWindowEnd end) {
        if (round <= Round || end.Earliest < End.Latest || end.Latest < end.Earliest) {
            return;
        }
        if (const std::optional<TMonotonicBracket> continuous = ContinueClock(end)) {
            ContinuousClockBracket = *continuous;
        } else {
            if (Round && end.Utc < End.Utc + (end.Earliest - ContinuousClockBracket.Latest)) {
                // A rewind can repeat UTC labels that belonged to the old clock
                // epoch. Allow for how far UTC could have advanced before the rewind.
                PreviousUtcUpper = std::max(PreviousUtcUpper, End.Utc + (end.Latest - ContinuousClockBracket.Earliest));
            }
            ClockHistory.clear();
            // Both clocks report microseconds. Allow a tick for rounding at each read.
            ContinuousClockBracket = {end.Earliest - ClockPrecision, end.Latest + ClockPrecision};
        }
        Round = round;
        End = end;
        ClockHistory.push_back(end);
        if (ClockHistory.size() > MaxSamples(MaxWindow)) {
            ClockHistory.pop_front();
        }
        UpdateWindowStart();
        for (auto& [slotId, slot] : Slots) {
            TrimHistory(slot);
        }
    }

    void TStoragePoolCostWindow::UpdateWindowStart() {
        Start.reset();
        if (ClockHistory.empty() || End.Utc < TInstant::Zero() + Window) {
            return;
        }
        const TInstant target = End.Utc - Window;
        if (target < ClockHistory.front().Utc || target < PreviousUtcUpper) {
            return;
        }
        // Locate the advertised UTC start using actual reads in this clock epoch.
        // The end's monotonic bracket alone does not establish a UTC start.
        const auto next = std::lower_bound(ClockHistory.begin(), ClockHistory.end(), target,
            [](const TWindowEnd& observation, TInstant utc) { return observation.Utc < utc; });
        if (next->Utc == target) {
            Start = TMonotonicBracket{next->Earliest, next->Latest};
        } else {
            Start = TMonotonicBracket{(next - 1)->Earliest, next->Latest};
        }
    }

    void TStoragePoolCostWindow::TrimHistory(TSlot& slot) {
        // Limit pre-window charges after an outage, as well as history size.
        const TMonotonic oldest = End.Earliest - Window - HistoryPadding;
        const ui64 maxSamples = MaxSamples(Window);
        while (!slot.History.empty() && (slot.History.front().Opened < oldest || slot.History.size() > maxSamples)) {
            slot.History.pop_front();
        }
    }

    void TStoragePoolCostWindow::AddSample(const TVSlotId& slotId, TMonotonic received,
            const NKikimrBlobStorage::TVDiskConsumptionSample& sample) {
        if (!Round || sample.GetRound() != Round || received < End.Latest || !sample.GetTrackerIncarnation()) {
            return;
        }
        const auto it = Slots.find(slotId);
        if (it == Slots.end() || it->second.LastRound == Round) {
            return;
        }
        TSlot& slot = it->second;
        TSample point{End.Latest, received, sample.GetTrackerIncarnation(), {}, {}, {}, {}};
        if (sample.HasModeledCostNs()) {
            point.Charged = sample.GetModeledCostNs();
        }
        if (sample.HasBurstLowerNs() && sample.HasBurstUpperNs() && sample.GetBurstLowerNs() <= sample.GetBurstUpperNs()) {
            point.BurstLower = sample.GetBurstLowerNs();
            point.BurstUpper = sample.GetBurstUpperNs();
        }
        if (sample.HasFairShareNs() && sample.HasFairShareRemainder() && sample.GetFairShareRemainder() < 1'000'000) {
            point.Available = TIntegral{sample.GetFairShareNs(), sample.GetFairShareRemainder()};
        }
        slot.LastRound = Round;
        slot.History.push_back(std::move(point));
        TrimHistory(slot);
    }

    std::optional<ui64> TStoragePoolCostWindow::IntegralDelta(const TIntegral& early, const TIntegral& late) {
        if (late.Nanoseconds < early.Nanoseconds) {
            return std::nullopt;
        }
        ui64 delta = late.Nanoseconds - early.Nanoseconds;
        if (late.Millionths < early.Millionths) {
            if (!delta) {
                return std::nullopt;
            }
            --delta;
        }
        return delta;
    }

    TStoragePoolCostWindow::TBounds TStoragePoolCostWindow::SlotBounds(const TSlot& slot,
            const TMonotonicBracket& start) const {
        TBounds bounds;
        ui64 incarnation = 0;
        const TSample* early = nullptr;
        const TIntegral* firstInterior = nullptr;
        for (const TSample& point : slot.History) {
            if (point.Incarnation != incarnation) {
                incarnation = point.Incarnation;
                early = nullptr;
                firstInterior = nullptr;
            }
            if (point.Received <= start.Earliest) {
                early = &point;
            }
            if (point.Opened >= start.Latest && point.Received <= End.Earliest && point.Available) {
                if (firstInterior) {
                    const std::optional<ui64> delta = IntegralDelta(*firstInterior, *point.Available);
                    if (delta && (!bounds.AvailableNs || *delta > *bounds.AvailableNs)) {
                        bounds.AvailableNs = delta;
                    }
                } else {
                    firstInterior = &*point.Available;
                }
            }
        }
        if (early && slot.LastRound == Round) {
            // The late request was sent after the UTC read.
            // Its burst upper includes intervals whose red/green writers are still pending.
            const TSample& late = slot.History.back();
            if (late.Charged && early->Charged && *late.Charged >= *early->Charged) {
                bounds.ChargedNs = *late.Charged - *early->Charged;
            }
            if (late.BurstUpper && early->BurstLower && *late.BurstUpper >= *early->BurstLower) {
                bounds.BurstRedNs = *late.BurstUpper - *early->BurstLower;
            }
        }
        return bounds;
    }

    TStoragePoolCostWindow::TBounds TStoragePoolCostWindow::GetBounds(TBoxStoragePoolId poolId) const {
        const auto it = Pools.find(poolId);
        if (!Start || it == Pools.end() || it->second.MembershipSince > Start->Earliest) {
            return {};
        }
        TBounds total{0, 0, 0};
        for (const TVSlotId& slotId : it->second.Slots) {
            const auto slot = Slots.find(slotId);
            if (slot == Slots.end() || slot->second.PoolId != poolId) {
                return {};
            }
            const TBounds term = SlotBounds(slot->second, *Start);
            AddBound(total.ChargedNs, term.ChargedNs);
            AddBound(total.BurstRedNs, term.BurstRedNs);
            AddBound(total.AvailableNs, term.AvailableNs);
        }
        return total;
    }

} // namespace NKikimr::NBsController
