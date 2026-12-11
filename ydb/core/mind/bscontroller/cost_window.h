#pragma once

#include "types.h"

#include <library/cpp/time_provider/monotonic.h>

#include <deque>
#include <map>
#include <optional>
#include <set>

class ITimeProvider;
namespace NMonotonic {
    class IMonotonicTimeProvider;
}

namespace NKikimrBlobStorage {
    class TVDiskConsumptionSample;
}

namespace NKikimr::NBsController {

    class TStoragePoolCostWindow {
    public:
        static constexpr TDuration DefaultWindow = TDuration::Minutes(5);
        static constexpr TDuration RoundInterval = TDuration::Seconds(10);
        // Leave room for two interior replies even if a round starts a system-view tick late.
        static constexpr TDuration MinWindow = TDuration::Seconds(40);
        static constexpr TDuration MaxWindow = TDuration::Minutes(10);

        struct TWindowEnd {
            TMonotonic Earliest;
            TMonotonic Latest;
            TInstant Utc;
        };

        struct TBounds {
            std::optional<ui64> ChargedNs;
            std::optional<ui64> BurstRedNs;
            std::optional<ui64> AvailableNs;
        };

        void SetWindow(TDuration window);
        TDuration GetWindow() const;
        // Call after each committed membership change, including creation of an empty pool.
        void SetPool(TBoxStoragePoolId poolId, const std::set<TVSlotId>& slots, TMonotonic now);
        void RemovePool(TBoxStoragePoolId poolId);
        static TWindowEnd ReadWindowEnd(NMonotonic::IMonotonicTimeProvider& monotonic, ITimeProvider& utc);
        bool IsClockContinuousThrough(TWindowEnd next) const;
        void OpenRound(ui64 round, TWindowEnd end);
        // The controller verifies the epoch, sender and VDisk identity before accepting a reply.
        void AddSample(const TVSlotId& slotId, TMonotonic received, const NKikimrBlobStorage::TVDiskConsumptionSample& sample);
        TBounds GetBounds(TBoxStoragePoolId poolId) const;

    private:
        struct TIntegral {
            ui64 Nanoseconds;
            ui32 Millionths;
        };

        struct TSample {
            TMonotonic Opened;
            TMonotonic Received;
            ui64 Incarnation;
            std::optional<ui64> Charged;
            std::optional<ui64> BurstLower;
            std::optional<ui64> BurstUpper;
            std::optional<TIntegral> Available;
        };

        struct TSlot {
            TBoxStoragePoolId PoolId;
            ui64 LastRound;
            std::deque<TSample> History;
        };

        struct TPool {
            TMonotonic MembershipSince;
            std::set<TVSlotId> Slots;
        };

        struct TMonotonicBracket {
            TMonotonic Earliest;
            TMonotonic Latest;
        };

        TDuration Window = DefaultWindow;
        ui64 Round = 0;
        TWindowEnd End;
        TMonotonicBracket ContinuousClockBracket;
        std::deque<TWindowEnd> ClockHistory;
        TInstant PreviousUtcUpper;
        std::optional<TMonotonicBracket> Start;
        std::map<TBoxStoragePoolId, TPool> Pools;
        std::map<TVSlotId, TSlot> Slots;

        std::optional<TMonotonicBracket> ContinueClock(TWindowEnd next) const;
        void UpdateWindowStart();
        void TrimHistory(TSlot& slot);
        TBounds SlotBounds(const TSlot& slot, const TMonotonicBracket& start) const;
        static std::optional<ui64> IntegralDelta(const TIntegral& early, const TIntegral& late);
    };

} // namespace NKikimr::NBsController
