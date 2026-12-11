#include "light_bucket.h"

#include <algorithm>
#include <cmath>
#include <limits>
#include <type_traits>

namespace NKikimr {
namespace {

constexpr ui64 NsPerSecond = 1'000'000'000;

static_assert(std::atomic<ui64>::is_always_lock_free && std::atomic<i64>::is_always_lock_free
    && std::atomic<i32>::is_always_lock_free);

struct TUpdate {
    i64 Balance;
    ui64 RedNs;
};

// At the upper bound double rounds UINT64_MAX up to 2^64. Clamp before conversion.
ui64 SaturateToUi64(double value) {
    if (value >= static_cast<double>(std::numeric_limits<ui64>::max())) {
        return std::numeric_limits<ui64>::max();
    }
    return static_cast<ui64>(value);
}

TUpdate Calculate(i64 previousBalance, ui64 elapsedNs, double rate, i64 capacity, ui64 volume,
        TLockFreeLightBucket::EDebtLimit debtLimit) {
    i64 minBalance = std::numeric_limits<i64>::min();
    if (debtLimit == TLockFreeLightBucket::EDebtLimit::TwiceCapacity && capacity <= std::numeric_limits<i64>::max() / 2) {
        minBalance = -2 * capacity;
    }
    // A lower capacity can forgive some of the debt at the start of this interval.
    previousBalance = std::max(previousBalance, minBalance);
    const ui64 refill = SaturateToUi64(static_cast<double>(elapsedNs) * rate / NsPerSecond);

    i64 replenishedBalance;
    if (__builtin_add_overflow(previousBalance, refill, &replenishedBalance) || replenishedBalance > capacity) {
        replenishedBalance = capacity;
    }

    // Only refill acts during the elapsed interval. The withdrawal is instantaneous at its end.
    ui64 redNs = 0;
    if (replenishedBalance < 0) {
        redNs = elapsedNs;
    } else if (previousBalance < 0) {
        // Refill reached zero, so the rate is positive.
        const double recoveryNs = -static_cast<double>(previousBalance) * NsPerSecond / rate;
        redNs = std::min(elapsedNs, SaturateToUi64(std::ceil(recoveryNs)));
    }

    i64 nextBalance;
    if (__builtin_sub_overflow(replenishedBalance, volume, &nextBalance) || nextBalance < minBalance) {
        nextBalance = minBalance;
    }
    return {nextBalance, redNs};
}

} // namespace

ui64 TLockFreeLightBucket::TFullState::ElapsedTicks(ui64 now) const {
    return std::max(now, Timestamp) - Timestamp;
}

ui32 TLockFreeLightBucket::TCompactState::ElapsedTicks(ui32 now) const {
    // Unsigned subtraction handles a wrap. Within half a cycle, a larger delta is a stale reading.
    const ui32 elapsed = now - Timestamp;
    if (elapsed > std::numeric_limits<i32>::max()) {
        return 0;
    }
    return elapsed;
}

i32 TLockFreeLightBucket::TCompactState::SetBalance(i64 tokens) {
    tokens = std::clamp(tokens, std::numeric_limits<i32>::min() * Scale, std::numeric_limits<i32>::max() * Scale);
    // Keep the sign of even a one-token balance in the pair while its residual is held by another writer.
    const i64 bias = Scale - 1;
    if (tokens < 0) {
        Balance = static_cast<i32>((tokens - bias) / Scale);
    } else {
        Balance = static_cast<i32>((tokens + bias) / Scale);
    }
    return static_cast<i32>(tokens - Balance * Scale);
}

i64 TLockFreeLightBucket::CapacityLimit(ui64 capacity) {
    if constexpr (HasFullState) {
        return static_cast<i64>(std::min<ui64>(capacity, std::numeric_limits<i64>::max()));
    }
    return static_cast<i64>(std::min<ui64>(capacity, std::numeric_limits<i32>::max() * TCompactState::Scale));
}

ui64 TLockFreeLightBucket::NowNs() const {
    if (TimeProvider) {
        return TimeProvider->Now().NanoSeconds();
    }
    return SaturateToUi64(std::max(0.0, Timer.Passed()) * NsPerSecond);
}

ui64 TLockFreeLightBucket::NowTicks() const {
    if constexpr (HasFullState) {
        return NowNs();
    }
    return NowNs() / TCompactState::Scale;
}

TLockFreeLightBucket::TLockFreeLightBucket(ui64 capacityLimit, ui64 volumePerSecond,
        TIntrusivePtr<ITimeProvider> timeProvider, EDebtLimit debtLimit)
    : TimeProvider(std::move(timeProvider))
    , DebtLimit(debtLimit)
    , InitialTick(NowTicks())
    , LastPollTick(InitialTick)
    , LastBoundsTick(InitialTick)
    , Capacity(CapacityLimit(capacityLimit))
    , Rate(volumePerSecond)
{
    if constexpr (HasFullState) {
        FullState = {CapacityLimit(capacityLimit), InitialTick};
    } else {
        CompactState = {0, static_cast<ui32>(InitialTick)};
        Residual.store(CompactState.SetBalance(CapacityLimit(capacityLimit)), std::memory_order_relaxed);
    }
}

template<class TState>
TLockFreeLightBucket::TClaimedInterval TLockFreeLightBucket::Update(TState& storage, ui64 volume) {
    using TTimestamp = decltype(TState::Timestamp);
    constexpr bool compact = std::is_same_v<TState, TCompactState>;
    // Reading a new setting acquires the setter's preceding Take(0).
    // The balance CAS orders withdrawals by its own modification order.
    i32 claimedResidual = 0;
    i32 nextResidual = 0;
    if constexpr (compact) {
        // Claim once across CAS retries. Overlapping updates may apply a correction later.
        // This atomic transfers token counts only and does not publish the paired state.
        claimedResidual = Residual.exchange(0, std::memory_order_relaxed);
    }
    const std::atomic_ref<TState> state(storage);
    TState previous = state.load(std::memory_order_acquire);
    TState next;
    TUpdate update;
    ui64 elapsedNs;
    ui64 pollTick;
    do {
        pollTick = NowTicks();
        const TTimestamp now = static_cast<TTimestamp>(pollTick);
        const TTimestamp elapsed = previous.ElapsedTicks(now);
        next.Timestamp = previous.Timestamp + elapsed;
        elapsedNs = static_cast<ui64>(elapsed) * TState::Scale;
        const double rate = static_cast<double>(Rate.load(std::memory_order_acquire));
        const i64 previousBalance = static_cast<i64>(previous.Balance) * TState::Scale + claimedResidual;
        update = Calculate(previousBalance, elapsedNs, rate, Capacity.load(std::memory_order_acquire), volume, DebtLimit);
        if constexpr (compact) {
            nextResidual = next.SetBalance(update.Balance);
        } else {
            next.Balance = update.Balance;
        }
    } while (!state.compare_exchange_weak(previous, next, std::memory_order_release, std::memory_order_acquire));

    if constexpr (compact) {
        if (nextResidual != 0) {
            // Another writer may already have returned its residual since our exchange.
            Residual.fetch_add(nextResidual, std::memory_order_relaxed);
        }
    }
    return {pollTick, update.RedNs, elapsedNs - update.RedNs};
}

void TLockFreeLightBucket::Publish(const TClaimedInterval& interval) {
    if (!interval.RedNs && !interval.GreenNs) {
        return;
    }
    // Keep the full-width end tick even with compact bucket state. An earlier writer
    // can publish after a later one, so only advance the high-water mark.
    ui64 latest = LatestPublishedTick.load(std::memory_order_relaxed);
    while (latest < interval.PollTick && !LatestPublishedTick.compare_exchange_weak(latest, interval.PollTick,
            std::memory_order_relaxed, std::memory_order_relaxed)) {
    }
    // Publication can lag the state CAS. Each RMW extends the release sequence of the
    // earlier contributions, including their updates to LatestPublishedTick.
    if (interval.RedNs > 0) {
        RedNs.fetch_add(interval.RedNs, std::memory_order_release);
    }
    if (interval.GreenNs > 0) {
        GreenNs.fetch_add(interval.GreenNs, std::memory_order_release);
    }
}

TLockFreeLightBucket::TClaimedInterval TLockFreeLightBucket::Claim(ui64 volume) {
    if constexpr (HasFullState) {
        return Update(FullState, volume);
    } else {
        return Update(CompactState, volume);
    }
}

ui64 TLockFreeLightBucket::TakeAndGetTick(ui64 volume) {
    const TClaimedInterval interval = Claim(volume);
    Publish(interval);
    return interval.PollTick;
}

void TLockFreeLightBucket::Take(ui64 volume) {
    TakeAndGetTick(volume);
}

void TLockFreeLightBucket::Take(ui64 volume, ui64 capacityLimit) {
    if (CapacityLimit(capacityLimit) != Capacity.load(std::memory_order_acquire)) {
        SetCapacity(capacityLimit);
    }
    Take(volume);
}

std::pair<ui64, ui64> TLockFreeLightBucket::OverflowStats() {
    Take(0);
    return {GreenNs.load(std::memory_order_relaxed), RedNs.load(std::memory_order_relaxed)};
}

bool TLockFreeLightBucket::RecordBoundsPoll(ui64 pollTick, ui64 end) {
    if (!LastBoundsTick || pollTick < *LastBoundsTick || end < pollTick) {
        LastBoundsTick.reset();
        return false;
    }
    if constexpr (!HasFullState) {
        // The last poll settled the state at least through LastPollTick. A larger gap
        // could hide one or more wraps of the compact timestamp.
        if (end - LastPollTick > static_cast<ui64>(std::numeric_limits<i32>::max())) {
            LastBoundsTick.reset();
            return false;
        }
    }
    LastPollTick = pollTick;
    LastBoundsTick = end;
    return true;
}

std::optional<TLockFreeLightBucket::TRedTimeBounds> TLockFreeLightBucket::SampleRedTimeBounds() {
    return FinishRedTimeSample(TakeAndGetTick(0));
}

std::optional<TLockFreeLightBucket::TRedTimeBounds> TLockFreeLightBucket::FinishRedTimeSample(ui64 pollTick) {
    // Acquiring the totals makes each contribution's end tick visible in the high-water
    // mark. Read the clock last and reject it if it predates any of those contributions.
    const ui64 red = RedNs.load(std::memory_order_acquire);
    const ui64 green = GreenNs.load(std::memory_order_acquire);
    const ui64 latestPublished = LatestPublishedTick.load(std::memory_order_relaxed);
    const ui64 end = NowTicks();
    if (end < latestPublished || !RecordBoundsPoll(pollTick, end)) {
        LastBoundsTick.reset();
        return std::nullopt;
    }
    ui64 elapsedNs = end - InitialTick;
    if constexpr (!HasFullState) {
        elapsedNs *= TCompactState::Scale;
    }
    if (green > elapsedNs || red > elapsedNs - green) {
        LastBoundsTick.reset();
        return std::nullopt;
    }
    return TRedTimeBounds{red, elapsedNs - green};
}

void TLockFreeLightBucket::SetReplenishmentRateAndPollBounds(ui64 volumePerSecond) {
    const ui64 pollTick = TakeAndGetTick(0);
    Rate.store(volumePerSecond, std::memory_order_release);
    RecordBoundsPoll(pollTick, pollTick);
}

void TLockFreeLightBucket::SetReplenishmentRate(ui64 volumePerSecond) {
    Take(0);
    Rate.store(volumePerSecond, std::memory_order_release);
}

void TLockFreeLightBucket::SetCapacity(ui64 capacityLimit) {
    Take(0);
    Capacity.store(CapacityLimit(capacityLimit), std::memory_order_release);
}

} // namespace NKikimr
