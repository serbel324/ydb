#include "cost_window.h"

#include <ydb/core/protos/blobstorage.pb.h>

#include <limits>

namespace NKikimr::NBsController {
    namespace {

        void AddBound(std::optional<ui64>& total, const std::optional<ui64>& term) {
            if (!total || !term || *term > std::numeric_limits<ui64>::max() - *total) {
                total.reset();
            } else {
                *total += *term;
            }
        }

    } // anonymous namespace

    void TStoragePoolCostWindow::SetWindow(TDuration window) {
        if (Window == window) {
            return;
        }
        Window = window;
        for (auto& [slotId, slot] : Slots) {
            TrimHistory(slot);
        }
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

    void TStoragePoolCostWindow::OpenRound(ui64 round, TMonotonic opened) {
        if (round <= Round || opened < Opened) {
            return;
        }
        Round = round;
        Opened = opened;
        for (auto& [slotId, slot] : Slots) {
            TrimHistory(slot);
        }
    }

    void TStoragePoolCostWindow::TrimHistory(TSlot& slot) {
        const TMonotonic start = Opened - Window;
        // A round can straddle the start, so its predecessor may be the nearest outer baseline.
        // Older readings would charge work from a preceding outage to the current window.
        const TMonotonic oldest = start - RoundInterval - RoundInterval;
        while (!slot.History.empty() && slot.History.front().Opened < oldest) {
            slot.History.pop_front();
        }
        // Keep only the closest pre-window reading, and cap history if extra rounds open unusually fast.
        const ui64 maxSamples = Window.MicroSeconds() / RoundInterval.MicroSeconds() + 3;
        while (slot.History.size() > 1 &&
                (slot.History[1].Received <= start || slot.History.size() > maxSamples)) {
            slot.History.pop_front();
        }
    }

    void TStoragePoolCostWindow::AddSample(const TVSlotId& slotId, TMonotonic received,
            const NKikimrBlobStorage::TVDiskConsumptionSample& sample) {
        if (!Round || sample.GetRound() != Round || received < Opened || !sample.GetTrackerIncarnation()) {
            return;
        }
        const auto it = Slots.find(slotId);
        if (it == Slots.end() || it->second.LastRound == Round) {
            return;
        }
        TSlot& slot = it->second;
        TSample point{Opened, received, sample.GetTrackerIncarnation(), {}, {}, {}, {}};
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

    TStoragePoolCostWindow::TBounds TStoragePoolCostWindow::SlotBounds(const TSlot& slot, TMonotonic start) const {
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
            if (point.Received <= start) {
                early = &point;
            }
            if (point.Opened >= start && point.Received <= Opened && point.Available) {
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
            // The late reading follows the opening of the round at the window end.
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
        if (!Round || !Window || it == Pools.end() || Opened - it->second.MembershipSince < Window) {
            return {};
        }
        const TMonotonic start = Opened - Window;
        TBounds total{0, 0, 0};
        for (const TVSlotId& slotId : it->second.Slots) {
            const auto slot = Slots.find(slotId);
            if (slot == Slots.end() || slot->second.PoolId != poolId) {
                return {};
            }
            const TBounds term = SlotBounds(slot->second, start);
            AddBound(total.ChargedNs, term.ChargedNs);
            AddBound(total.BurstRedNs, term.BurstRedNs);
            AddBound(total.AvailableNs, term.AvailableNs);
        }
        return total;
    }

} // namespace NKikimr::NBsController
