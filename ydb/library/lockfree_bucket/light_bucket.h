#pragma once

#include <library/cpp/time_provider/time_provider.h>
#include <util/system/hp_timer.h>

#include <atomic>
#include <optional>
#include <utility>

namespace NKikimr {

// Starts full. Negative balance is red, and zero or positive balance is green.
// With lock-free 128-bit CAS, the balance is i64 and timestamps are in nanoseconds.
// Otherwise the pair holds an i32 balance in units of 1,000 and a microsecond timestamp.
// A separate residual carries the rounding difference between compact updates.
// In that case, take or poll within 2^31 - 1 microseconds (~35m47s) of the previous update.
class TLockFreeLightBucket {
public:
    enum class EDebtLimit : ui8 {
        Unbounded = 0,
        TwiceCapacity,
    };

    TLockFreeLightBucket(ui64 capacityLimit, ui64 volumePerSecond, TIntrusivePtr<ITimeProvider> timeProvider = {},
        EDebtLimit debtLimit = EDebtLimit::Unbounded);

    // Refill is rounded down to whole tokens per elapsed interval.
    void Take(ui64 volume);
    // Apply a live capacity change before charging the request.
    void Take(ui64 volume, ui64 capacityLimit);
    // Cumulative {green, red} including idle time through this poll. An overlapping
    // writer can finish adding its interval after the counters have been sampled.
    std::pair<ui64, ui64> OverflowStats();
    struct TRedTimeBounds {
        ui64 LowerNs;
        ui64 UpperNs;
    };

    // Single sampler. Bounds cover cumulative red time through the final bucket clock reading.
    // A clock discontinuity or an ambiguous compact timestamp invalidates future samples.
    std::optional<TRedTimeBounds> SampleRedTimeBounds();
    // The same sampler can use periodic rate updates to establish compact timestamp continuity
    // between samples, even while the consumer of the bounds is disconnected.
    void SetReplenishmentRateAndPollBounds(ui64 volumePerSecond);
    void SetReplenishmentRate(ui64 volumePerSecond);
    void SetCapacity(ui64 capacityLimit);

private:
    friend struct TLockFreeLightBucketTestPeer;

    struct TClaimedInterval {
        ui64 PollTick;
        ui64 RedNs;
        ui64 GreenNs;
    };

    struct alignas(16) TFullState {
        static constexpr i64 Scale = 1;
        i64 Balance;
        ui64 Timestamp;
        ui64 ElapsedTicks(ui64 now) const;
    };

    struct alignas(8) TCompactState {
        static constexpr i64 Scale = 1'000;
        i32 Balance;
        ui32 Timestamp;
        ui32 ElapsedTicks(ui32 now) const;
        i32 SetBalance(i64 tokens);
    };

    static_assert(sizeof(TFullState) == 2 * sizeof(ui64));
    static_assert(sizeof(TCompactState) == sizeof(ui64));
    static_assert(std::atomic_ref<TCompactState>::is_always_lock_free);
    static constexpr bool HasFullState = std::atomic_ref<TFullState>::is_always_lock_free;

    static i64 CapacityLimit(ui64 capacity);
    ui64 NowNs() const;
    ui64 NowTicks() const;
    ui64 TakeAndGetTick(ui64 volume);
    bool RecordBoundsPoll(ui64 pollTick, ui64 end);
    std::optional<TRedTimeBounds> FinishRedTimeSample(ui64 pollTick);
    TClaimedInterval Claim(ui64 volume);
    void Publish(const TClaimedInterval& interval);
    template<class TState>
    TClaimedInterval Update(TState& storage, ui64 volume);

    const THPTimer Timer;
    const TIntrusivePtr<ITimeProvider> TimeProvider;
    const EDebtLimit DebtLimit;
    const ui64 InitialTick;
    ui64 LastPollTick;
    std::optional<ui64> LastBoundsTick;
    std::atomic<i64> Capacity;
    std::atomic<ui64> Rate;
    std::atomic<ui64> GreenNs{0};
    std::atomic<ui64> RedNs{0};
    std::atomic<ui64> LatestPublishedTick{0};
    std::atomic<i32> Residual{0};

    // Use the same cache-line alignment as TLockFreeBucket while keeping each CAS operand its native width.
    union alignas(128) {
        TFullState FullState;
        TCompactState CompactState;
    };
};

} // namespace NKikimr
