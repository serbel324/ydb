#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/common.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/ut_helpers.h>

#include <ydb/core/blobstorage/vdisk/common/vdisk_config.h>
#include <ydb/core/sys_view/common/events.h>

#include <util/string/printf.h>
#include <util/system/type_name.h>

constexpr bool VERBOSE = false;

void SetupEnv(const TBlobStorageGroupInfo::TTopology& topology, std::unique_ptr<TEnvironmentSetup>& env,
        ui32& groupSize, TBlobStorageGroupType& groupType, ui32& groupId, std::vector<ui32>& pdiskLayout,
        ui32 burstThresholdNs = 0, float diskTimeAvailableScale = 1) {
    groupSize = topology.TotalVDisks;
    groupType = topology.GType;
    env.reset(new TEnvironmentSetup({
        .NodeCount = groupSize,
        .Erasure = groupType,
        .VDiskConfigPreprocessor = [](TVDiskConfig& config) {
            for (TCostMetricsParameters& parameters : config.CostMetricsParametersByMedia) {
                parameters.TimeProvider = TAppData::TimeProvider;
            }
        },
        .DiskType = NPDisk::EDeviceType::DEVICE_TYPE_ROT,
        .BurstThresholdNs = burstThresholdNs,
        .DiskTimeAvailableScale =  diskTimeAvailableScale,
    }));

    env->CreateBoxAndPool(1, 1);
    env->Sim(TDuration::Seconds(30));

    NKikimrBlobStorage::TConfigRequest request;
    request.AddCommand()->MutableQueryBaseConfig();
    auto response = env->Invoke(request);

    const auto& baseConfig = response.GetStatus(0).GetBaseConfig();
    UNIT_ASSERT_VALUES_EQUAL(baseConfig.GroupSize(), 1);
    groupId = baseConfig.GetGroup(0).GetGroupId();
    pdiskLayout = MakePDiskLayout(baseConfig, topology, groupId);
}

auto GetHostedVDiskCounters(TEnvironmentSetup& env, const TBlobStorageGroupInfo::TTopology& topology, ui32 groupId) {
    NKikimrBlobStorage::TConfigRequest request;
    request.AddCommand()->MutableQueryBaseConfig();
    const auto response = env.Invoke(request);
    std::vector<TIntrusivePtr<NMonitoring::TDynamicCounters>> result;
    for (const auto& vslot : response.GetStatus(0).GetBaseConfig().GetVSlot()) {
        if (vslot.GetGroupId() != groupId) {
            continue;
        }
        const auto& id = vslot.GetVSlotId();
        const ui32 order = topology.GetOrderNumber(TVDiskIdShort(vslot.GetFailRealmIdx(),
                vslot.GetFailDomainIdx(), vslot.GetVDiskIdx()));
        auto counters = GetServiceCounters(env.Runtime->GetNode(id.GetNodeId())->AppData->Counters, "vdisks");
        for (const auto& [label, value] : std::initializer_list<std::pair<TString, TString>>{
                {"storagePool", env.StoragePoolName}, {"group", ToString(groupId)},
                {"orderNumber", Sprintf("%02u", order)}, {"pdisk", Sprintf("%09u", id.GetPDiskId())},
                {"media", "rot"}}) {
            counters = counters->FindSubgroup(label, value);
            UNIT_ASSERT_C(counters, "Missing " << label << "=" << value << " for VSlot " << id.ShortDebugString());
        }
        result.push_back(counters);
    }
    UNIT_ASSERT_VALUES_EQUAL(result.size(), topology.TotalVDisks);
    return result;
}

Y_UNIT_TEST_SUITE(VDiskDbStat) {
    Y_UNIT_TEST(QueuedTabletAndHugeReportsReleaseFreshBarriers) {
        TTestCtxBase ctx({
            .NodeCount = 1,
            .Erasure = TBlobStorageGroupType::ErasureNone,
            .VDiskConfigPreprocessor = [](TVDiskConfig& config) { config.BarrierValidation = true; },
        });
        ctx.CreateOneGroup();
        auto& env = *ctx.Env;
        const auto info = env.GetGroupInfo(ctx.GroupId);
        const auto disk = info->GetVDiskId(0);
        const auto service = info->GetActorId(0);
        const auto counters = GetHostedVDiskCounters(env, info->GetTopology(), ctx.GroupId).front();
        const auto memHull = counters->FindSubgroup("subsystem", "memhull");
        UNIT_ASSERT(memHull);
        const auto freshIndex = memHull->FindCounter("MemTotal:FreshIndex");
        UNIT_ASSERT(freshIndex);
        const auto emptyBytes = freshIndex->Val();

        constexpr ui64 tablet = 42;
        auto advanceBarrier = [&](ui32 step) {
            env.WithQueueId(disk, NKikimrBlobStorage::PutTabletLog, [&](TActorId queue) {
                auto result = env.SyncQuery<TEvBlobStorage::TEvVCollectGarbageResult, TEvBlobStorage::TEvVCollectGarbage>(
                    queue, tablet, 1, step, 0, true, 1, step, true, nullptr, nullptr, disk, TInstant::Max());
                UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus(), NKikimrProto::OK);
            });
        };
        advanceBarrier(17);
        UNIT_ASSERT_GT(freshIndex->Val(), emptyBytes);

        std::vector<std::unique_ptr<IEventHandle>> bootstraps;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != TEvents::TSystem::Bootstrap) {
                return true;
            }
            if (const auto* actor = env.Runtime->GetActor(ev->GetRecipientRewrite())) {
                const auto type = TypeName(*actor);
                if (type.EndsWith("::TTabletStatActor") || type.EndsWith("::THugeStatActor")) {
                    bootstraps.push_back(std::move(ev));
                    return false;
                }
            }
            return true;
        };
        const auto tabletEdge = env.Runtime->AllocateEdgeActor(service.NodeId());
        const auto hugeEdge = env.Runtime->AllocateEdgeActor(service.NodeId());
        env.Runtime->Send(new IEventHandle(service, tabletEdge,
            new TEvBlobStorage::TEvVDbStat(disk, tablet, true)), service.NodeId());
        env.Runtime->Send(new IEventHandle(service, hugeEdge, new TEvBlobStorage::TEvVDbStat(disk,
            NKikimrBlobStorage::StatHugeAction, NKikimrBlobStorage::StatHugeType, true)), service.NodeId());
        const auto deadline = env.Now() + TDuration::Minutes(1);
        env.Runtime->Sim([&] { return bootstraps.size() < 2 && env.Now() < deadline; });
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(bootstraps.size(), 2);

        env.SyncQuery<TEvCompactVDiskResult, TEvCompactVDisk>(service,
            Mask(EHullDbType::Barriers), TEvCompactVDisk::EMode::FRESH_ONLY);
        env.Sim();
        UNIT_ASSERT_VALUES_EQUAL(freshIndex->Val(), emptyBytes);
        advanceBarrier(18);

        for (auto& ev : bootstraps) {
            env.Runtime->Send(std::move(ev), service.NodeId());
        }
        const auto tabletReport = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVDbStatResult>(tabletEdge);
        const auto hugeReport = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVDbStatResult>(hugeEdge);
        UNIT_ASSERT_VALUES_EQUAL(tabletReport->Get()->Record.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_STRING_CONTAINS(tabletReport->Get()->Record.GetData(), "Collect:[1:17]");
        UNIT_ASSERT_VALUES_EQUAL(hugeReport->Get()->Record.GetStatus(), NKikimrProto::OK);
    }
}

template <typename TInflightActor>
void TestVDiskAdvancedCost(const TBlobStorageGroupInfo::TTopology& topology, TInflightActor* actor) {
    std::unique_ptr<TEnvironmentSetup> env;
    ui32 groupSize;
    TBlobStorageGroupType groupType;
    ui32 groupId;
    std::vector<ui32> pdiskLayout;
    SetupEnv(topology, env, groupSize, groupType, groupId, pdiskLayout);

    const auto vdiskCounters = GetHostedVDiskCounters(*env, topology, groupId);
    auto getCost = [&]() {
        ui64 cost = 0;
        for (const auto& counters : vdiskCounters) {
            UNIT_ASSERT(!counters->FindSubgroup("subsystem", "cost"));
            auto advancedCost = counters->FindSubgroup("subsystem", "advancedCost");
            UNIT_ASSERT(advancedCost);
            auto available = advancedCost->FindCounter("DiskTimeAvailableCtr");
            UNIT_ASSERT(available);
            UNIT_ASSERT_GT(available->Val(), 0);
            for (const TString& operation : {"read", "write"}) {
                auto group = advancedCost->FindSubgroup("operation", operation);
                UNIT_ASSERT(group);
                auto counter = group->FindCounter("UserDiskCost");
                UNIT_ASSERT(counter);
                cost += counter->Val();
            }
        }
        return cost;
    };
    auto getDSProxyCost = [&]() {
        ui64 cost = 0;
        for (ui32 nodeId = 1; nodeId <= groupSize; ++nodeId) {
            auto* appData = env->Runtime->GetNode(nodeId)->AppData.get();
            cost += GetServiceCounters(appData->Counters, "dsproxynode")->
                    GetSubgroup("subsystem", "request")->
                    GetSubgroup("storagePool", env->StoragePoolName)->
                    GetCounter("DSProxyDiskCostNs", true)->Val();
        }
        return cost;
    };

    const ui64 costBefore = getCost();
    const ui64 dsproxyCostBefore = getDSProxyCost();
    actor->SetGroupId(TGroupId::FromValue(groupId));
    env->Runtime->Register(actor, 1);
    env->Sim(TDuration::Minutes(10));

    UNIT_ASSERT_GT(getCost(), costBefore);
    // DSProxy uses the QoS cost model, so its cost need not equal advancedCost.
    UNIT_ASSERT_GT(getDSProxyCost(), dsproxyCostBefore);
    UNIT_ASSERT_VALUES_EQUAL(actor->ResponsesByStatus[NKikimrProto::ERROR], 0);
    UNIT_ASSERT_GT(actor->ResponsesByStatus[NKikimrProto::OK], 0);
}

#define MAKE_TEST_W_DATASIZE(erasure, requestType, requests, inflight, dataSize)                        \
Y_UNIT_TEST(Test##requestType##erasure##Requests##requests##Inflight##inflight##BlobSize##dataSize) {   \
    auto groupType = TBlobStorageGroupType::Erasure##erasure;                                           \
    ui32 realms = (groupType == TBlobStorageGroupType::ErasureMirror3dc) ? 3 : 1;                       \
    ui32 domains = (groupType == TBlobStorageGroupType::ErasureMirror3dc) ? 3 : 8;                      \
    TBlobStorageGroupInfo::TTopology topology(groupType, realms, domains, 1, true);                     \
    auto actor = new TInflightActor##requestType({requests, inflight}, dataSize);                       \
    TestVDiskAdvancedCost(topology, actor);                                                            \
}

Y_UNIT_TEST_SUITE(CostMetricsPutMirror3dc) {
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 1, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 10, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 10000, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 2, 2, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 10, 10, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 100, 10, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 10000, 1000, 1000);
}

Y_UNIT_TEST_SUITE(CostMetricsPutBlock4Plus2) {
    MAKE_TEST_W_DATASIZE(4Plus2Block, Put, 1, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Put, 10, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Put, 10000, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Put, 2, 2, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Put, 10, 10, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Put, 100, 10, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Put, 10000, 1000, 1000);
}

Y_UNIT_TEST_SUITE(CostMetricsPutHugeMirror3dc) {
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 1, 1, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 10, 1, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 100, 1, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 2, 2, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 10, 10, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 100, 10, 2000000);
}

Y_UNIT_TEST_SUITE(CostMetricsGetMirror3dc) {
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 1, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 10, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 10000, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 2, 2, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 10, 10, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 100, 10, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 10000, 1000, 1000);
}

Y_UNIT_TEST_SUITE(CostMetricsGetBlock4Plus2) {
    MAKE_TEST_W_DATASIZE(4Plus2Block, Get, 1, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Get, 10, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Get, 10000, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Get, 2, 2, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Get, 10, 10, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Get, 100, 10, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Get, 10000, 1000, 1000);
}

Y_UNIT_TEST_SUITE(CostMetricsGetHugeMirror3dc) {
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 1, 1, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 10, 1, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 100, 1, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 2, 2, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 10, 10, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 100, 10, 2000000);
}

Y_UNIT_TEST_SUITE(CostMetricsPatchMirror3dc) {
    MAKE_TEST_W_DATASIZE(Mirror3dc, Patch, 1, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Patch, 10, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Patch, 100, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Patch, 2, 2, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Patch, 10, 10, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Patch, 100, 10, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Patch, 10000, 100, 1000);
}

Y_UNIT_TEST_SUITE(CostMetricsPatchBlock4Plus2) {
    MAKE_TEST_W_DATASIZE(4Plus2Block, Patch, 1, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Patch, 10, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Patch, 100, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Patch, 2, 2, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Patch, 10, 10, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Patch, 100, 10, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Patch, 10000, 100, 1000);
}

enum class ELoadDistribution : ui8 {
    DistributionBurst = 0,
    DistributionEvenly,
};

template <typename TInflightActor>
void TestBurst(ui32 requests, ui32 inflight, TDuration delay, ELoadDistribution loadDistribution,
        ui32 burstThresholdNs = 0, float diskTimeAvailableScale = 1) {
    TBlobStorageGroupInfo::TTopology topology(TBlobStorageGroupType::ErasureNone, 1, 1, 1, true);
    auto* actor = new TInflightActor({requests, inflight, delay}, 8_MB);
    std::unique_ptr<TEnvironmentSetup> env;
    ui32 groupSize;
    TBlobStorageGroupType groupType;
    ui32 groupId;
    std::vector<ui32> pdiskLayout;
    SetupEnv(topology, env, groupSize, groupType, groupId, pdiskLayout, burstThresholdNs,
            diskTimeAvailableScale);

    actor->SetGroupId(TGroupId::FromValue(groupId));
    env->Runtime->Register(actor, 1);
    env->Sim(TDuration::Minutes(10));

    ui64 redMs = env->AggregateVDiskCounters(env->StoragePoolName, groupSize, groupSize, groupId, pdiskLayout,
            "advancedCost", "BurstDetector_redMs");

    if (loadDistribution == ELoadDistribution::DistributionBurst) {
        UNIT_ASSERT_VALUES_UNEQUAL(redMs, 0);
    } else {
        UNIT_ASSERT_VALUES_EQUAL(redMs, 0);
    }
}

Y_UNIT_TEST_SUITE(BurstDetection) {
    Y_UNIT_TEST(TestPutEvenly) {
        TestBurst<TInflightActorPut>(10, 1, TDuration::Seconds(1), ELoadDistribution::DistributionEvenly);
    }

    Y_UNIT_TEST(TestPutBurst) {
        TestBurst<TInflightActorPut>(10, 10, TDuration::MilliSeconds(1), ELoadDistribution::DistributionBurst);
    }

    Y_UNIT_TEST(TestOverlySensitive) {
        // Allow each bounded burst to register in the millisecond counter.
        TestBurst<TInflightActorPut>(10, 1, TDuration::Seconds(1), ELoadDistribution::DistributionBurst, 1'000'000);
    }
}

void TestDiskTimeAvailableScaling() {
    TBlobStorageGroupInfo::TTopology topology(TBlobStorageGroupType::ErasureNone, 1, 1, 1, true);
    std::unique_ptr<TEnvironmentSetup> env;
    ui32 groupSize;
    TBlobStorageGroupType groupType;
    ui32 groupId;
    std::vector<ui32> pdiskLayout;
    SetupEnv(topology, env, groupSize, groupType, groupId, pdiskLayout, 0, 1);

    const auto vdiskCounters = GetHostedVDiskCounters(*env, topology, groupId);
    auto getAvailable = [&]() {
        ui64 value = 0;
        for (const auto& counters : vdiskCounters) {
            auto advancedCost = counters->FindSubgroup("subsystem", "advancedCost");
            UNIT_ASSERT(advancedCost);
            auto available = advancedCost->FindCounter("DiskTimeAvailableCtr");
            UNIT_ASSERT(available);
            value += available->Val();
        }
        return value;
    };
    const i64 test1 = getAvailable();
    UNIT_ASSERT_GT(test1, 0);

    // PDisk mock reports TrueMediaType=NVME even when configured as ROT.
    env->SetIcbControl(0, "VDiskControls.DiskTimeAvailableScaleNVME", 2'000);
    env->Sim(TDuration::Minutes(5));

    const i64 test2 = getAvailable();

    i64 delta = test1 * 2 - test2;

    UNIT_ASSERT_LE_C(std::abs(delta), 10, "Total time available: with scale=1 time=" << test1 <<
            ", with scale=2 time=" << test2);
}

Y_UNIT_TEST_SUITE(DiskTimeAvailable) {
    Y_UNIT_TEST(Scaling) {
        TestDiskTimeAvailableScaling();
    }
}

Y_UNIT_TEST_SUITE(VDiskConsumptionSampling) {
    Y_UNIT_TEST(RealVDiskReportsWriteBurstAndFairShareToStoragePool) {
        const TBlobStorageGroupInfo::TTopology topology(TBlobStorageGroupType::ErasureNone, 1, 1, 1, true);
        std::unique_ptr<TEnvironmentSetup> env;
        ui32 groupSize;
        TBlobStorageGroupType groupType;
        ui32 groupId;
        std::vector<ui32> pdiskLayout;
        SetupEnv(topology, env, groupSize, groupType, groupId, pdiskLayout, 1'000'000);

        const TIntrusivePtr<TBlobStorageGroupInfo> group = env->GetGroupInfo(groupId);
        const auto [nodeId, pdiskId, slotId] = DecomposeVDiskServiceId(group->GetActorId(0));
        // The PDisk mock can start without an expected slot count. Set it before
        // warming the window, while the actual group still occupies just one slot.
        constexpr ui32 expectedSlots = 4;
        const std::unique_ptr<NPDisk::TEvChangeExpectedSlotCountResult> change =
            env->SyncQuery<NPDisk::TEvChangeExpectedSlotCountResult, NPDisk::TEvChangeExpectedSlotCount>(
            MakeBlobStoragePDiskID(nodeId, pdiskId), expectedSlots, 1u);
        UNIT_ASSERT_VALUES_EQUAL(change->Status, NKikimrProto::OK);

        using TPoolRequest = NSysView::TEvSysView::TEvGetStoragePoolsRequest;
        using TPoolResponse = NSysView::TEvSysView::TEvGetStoragePoolsResponse;
        const auto readPool = [&]() -> NKikimrSysView::TStoragePoolInfo {
            const TActorId edge = env->Runtime->AllocateEdgeActor(nodeId);
            env->Runtime->SendToPipe(env->TabletId, edge, new TPoolRequest, 0, TTestActorSystem::GetPipeConfigWithRetries());
            const TAutoPtr<TEventHandle<TPoolResponse>> reply = env->WaitForEdgeActorEvent<TPoolResponse>(edge);
            const auto& record = reply->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.EntriesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(record.GetEntries(0).GetInfo().GetName(), env->StoragePoolName);
            return record.GetEntries(0).GetInfo();
        };

        const TIntrusivePtr<NMonitoring::TDynamicCounters> advancedCost =
            GetHostedVDiskCounters(*env, topology, groupId).front()->FindSubgroup("subsystem", "advancedCost");
        UNIT_ASSERT(advancedCost);
        const TIntrusivePtr<NMonitoring::TDynamicCounters> writes = advancedCost->FindSubgroup("operation", "write");
        UNIT_ASSERT(writes);
        const NMonitoring::TDynamicCounters::TCounterPtr userWriteCost = writes->FindCounter("UserDiskCost");
        const NMonitoring::TDynamicCounters::TCounterPtr redMs = advancedCost->FindCounter("BurstDetector_redMs");
        const NMonitoring::TDynamicCounters::TCounterPtr fairShare = advancedCost->FindCounter("DiskTimeFairShareNs");
        UNIT_ASSERT(userWriteCost && redMs && fairShare);

        env->Sim(TDuration::Minutes(6));
        const NKikimrSysView::TStoragePoolInfo before = readPool();
        UNIT_ASSERT(before.HasConsumedDiskTimeUpperBoundNs());
        UNIT_ASSERT(before.HasBurstVDiskTimeUpperBoundNs());
        UNIT_ASSERT(before.HasAvailableDiskTimeLowerBoundNs());
        constexpr i64 fairShareNsPerSecond = 1'000'000'000 / expectedSlots;
        UNIT_ASSERT_VALUES_EQUAL(fairShare->Val(), fairShareNsPerSecond);
        const i64 writeCostBefore = userWriteCost->Val();
        const i64 redMsBefore = redMs->Val();
        const TInstant writeStarted = env->Now();
        constexpr ui32 blobSize = 8_MB;
        env->PutBlob(groupId, TLogoBlobID(42, 1, 1, 0, blobSize, 0), TString(blobSize, 'x'));
        env->Sim(TDuration::Seconds(2)); // Let the millisecond burst counter settle.
        const i64 chargeNs = userWriteCost->Val() - writeCostBefore;
        const i64 burstMs = redMs->Val() - redMsBefore;
        const TInstant measurementFinished = env->Now();
        env->Sim(TDuration::Seconds(40));

        const NKikimrSysView::TStoragePoolInfo pool = readPool();
        const TDuration window = TDuration::Minutes(5);
        UNIT_ASSERT_VALUES_EQUAL(pool.GetDiskTimeWindowDuration(), static_cast<i64>(window.MicroSeconds()));
        // Both fixture clocks follow the simulation clock, which we leave undisturbed here.
        const TInstant end = TInstant::MicroSeconds(pool.GetDiskTimeWindowEnd());
        UNIT_ASSERT(end - window < writeStarted && measurementFinished < end);
        UNIT_ASSERT_GT(chargeNs, 0);
        UNIT_ASSERT_GT(burstMs, 0);
        UNIT_ASSERT(pool.HasConsumedDiskTimeUpperBoundNs());
        UNIT_ASSERT(pool.HasBurstVDiskTimeUpperBoundNs());
        UNIT_ASSERT(pool.HasAvailableDiskTimeLowerBoundNs());
        UNIT_ASSERT_GE(pool.GetConsumedDiskTimeUpperBoundNs(), static_cast<ui64>(chargeNs));
        // The monitoring counter rounds each cumulative endpoint down to milliseconds.
        const ui64 observedBurstLowerNs = static_cast<ui64>(burstMs - 1) * 1'000'000 + 1;
        UNIT_ASSERT_GE(pool.GetBurstVDiskTimeUpperBoundNs(), observedBurstLowerNs);
        UNIT_ASSERT_VALUES_EQUAL(fairShare->Val(), fairShareNsPerSecond);
        // Interior samples omit at most a minute at the edges with the simulated cadence.
        UNIT_ASSERT_GE(pool.GetAvailableDiskTimeLowerBoundNs(), static_cast<ui64>(240 * fairShareNsPerSecond));
        UNIT_ASSERT_LE(pool.GetAvailableDiskTimeLowerBoundNs(), static_cast<ui64>(300 * fairShareNsPerSecond));
    }

    Y_UNIT_TEST(OnlyFreshRepliesFromCurrentVDiskReachController) {
        TTestCtxBase ctx({.NodeCount = 1, .Erasure = TBlobStorageGroupType::ErasureNone});
        ctx.CreateOneGroup();
        TEnvironmentSetup& env = *ctx.Env;
        const TIntrusivePtr<TBlobStorageGroupInfo> group = env.GetGroupInfo(ctx.GroupId);
        const TVDiskID disk = group->GetVDiskId(0);
        const auto [nodeId, pdiskId, slotId] = DecomposeVDiskServiceId(group->GetActorId(0));
        const TActorId warden = env.Runtime->GetNode(nodeId)->ActorSystem->LookupLocalService(
            MakeBlobStorageNodeWardenID(nodeId));

        using TReport = TEvBlobStorage::TEvControllerUpdateDiskStatus;
        std::vector<NKikimrBlobStorage::TVDiskConsumptionSample> reports;
        std::unique_ptr<IEventHandle> held;
        bool holdLocalReplies = false;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
            if (event->Type != TReport::EventType) {
                return true;
            }
            const auto& record = event->Get<TReport>()->Record;
            for (const auto& sample : record.GetConsumptionSamples()) {
                const TVDiskID sampledDisk = VDiskIDFromVDiskID(sample.GetVDiskId());
                UNIT_ASSERT(IsDynamicGroup(sampledDisk.GroupID));
                if (sampledDisk != disk) {
                    continue;
                }
                if (event->GetRecipientRewrite() == warden && holdLocalReplies) {
                    if (!held) {
                        held = std::move(event);
                    }
                    return false;
                }
                if (event->GetTypeRewrite() == TEvTabletPipe::EvSend && event->Sender == warden) {
                    UNIT_ASSERT_VALUES_EQUAL(record.VDisksMetricsSize(), 0);
                    UNIT_ASSERT_VALUES_EQUAL(sample.GetVSlotId().GetNodeId(), nodeId);
                    UNIT_ASSERT_VALUES_EQUAL(sample.GetVSlotId().GetPDiskId(), pdiskId);
                    UNIT_ASSERT_VALUES_EQUAL(sample.GetVSlotId().GetVSlotId(), slotId);
                    UNIT_ASSERT(sample.HasModeledCostNs());
                    reports.push_back(sample);
                }
            }
            return true;
        };
        env.Sim(TDuration::Seconds(25));
        UNIT_ASSERT_GE(reports.size(), 2);
        const ui64 incarnation = reports.back().GetTrackerIncarnation();
        UNIT_ASSERT(incarnation);
        UNIT_ASSERT_GT(reports.back().GetRound(), reports.front().GetRound());
        UNIT_ASSERT_VALUES_EQUAL(reports.front().GetTrackerIncarnation(), incarnation);

        // Dropping samples across several requests must also suppress reports on the periodic metrics path.
        holdLocalReplies = true;
        reports.clear();
        env.Sim(TDuration::Seconds(25));
        UNIT_ASSERT(held);
        UNIT_ASSERT(reports.empty());
        const ui64 staleRound = held->Get<TReport>()->Record.GetConsumptionSamples(0).GetRound();
        holdLocalReplies = false;
        env.Runtime->Send(std::move(held), nodeId);
        env.Sim(TDuration::Seconds(15));
        UNIT_ASSERT(!reports.empty());
        for (const auto& sample : reports) {
            UNIT_ASSERT_GT(sample.GetRound(), staleRound);
        }

        // This time, release a reply from the current round just after restarting that same physical slot.
        holdLocalReplies = true;
        const TInstant deadline = env.Now() + TDuration::Seconds(15);
        env.Runtime->Sim([&] { return !held && env.Now() < deadline; });
        UNIT_ASSERT(held);
        reports.clear();
        holdLocalReplies = false;
        env.Runtime->Send(new IEventHandle(warden, {}, new TEvBlobStorage::TEvAskRestartVDisk(pdiskId, disk)), nodeId);
        env.Runtime->Send(std::move(held), nodeId);
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT(!reports.empty());
        for (const auto& sample : reports) {
            UNIT_ASSERT_UNEQUAL(sample.GetTrackerIncarnation(), incarnation);
        }
        env.Runtime->FilterFunction = {};
    }
}

template <typename TInflightActor>
void TestDSProxyAndVDiskEqualByteCounters(TInflightActor* actor) {
    std::unique_ptr<TEnvironmentSetup> env;
    ui32 groupSize;
    TBlobStorageGroupType groupType;
    ui32 groupId;
    std::vector<ui32> pdiskLayout;
    TBlobStorageGroupInfo::TTopology topology(TBlobStorageGroupType::ErasureMirror3dc, 3, 3, 1, true);
    SetupEnv(topology, env, groupSize, groupType, groupId, pdiskLayout);
    actor->SetGroupId(TGroupId::FromValue(groupId));
    env->Runtime->Register(actor, 1);
    env->Sim(TDuration::Minutes(10));
    ui64 dsproxyCounter = 0;
    ui64 vdiskCounter = 0;

    for (ui32 nodeId = 1; nodeId <= groupSize; ++nodeId) {
        auto* appData = env->Runtime->GetNode(nodeId)->AppData.get();
        for(auto sizeClass : {"256", "4096", "262144", "1048576", "16777216", "4194304"})
            dsproxyCounter += GetServiceCounters(appData->Counters, "dsproxynode")->
                    GetSubgroup("subsystem", "request")->
                    GetSubgroup("storagePool", env->StoragePoolName)->
                    GetSubgroup("handleClass", "PutTabletLog")->
                    GetSubgroup("sizeClass", sizeClass)->
                    GetCounter("generatedSubrequestBytes")->Val();
    }
    vdiskCounter = env->AggregateVDiskCountersWithHandleClass(env->StoragePoolName, groupSize, groupSize, groupId, pdiskLayout,
            "PutTabletLog", "requestBytes");
    if constexpr(VERBOSE) {
        for (ui32 i = 1; i <= groupSize; ++i) {
            Cerr << " ##################### Node " << i << " ##################### " << Endl;
            env->Runtime->GetNode(i)->AppData->Counters->OutputPlainText(Cerr);
        }
    }
    UNIT_ASSERT(dsproxyCounter != 0);
    UNIT_ASSERT_VALUES_EQUAL(dsproxyCounter, vdiskCounter);
}


Y_UNIT_TEST_SUITE(TestDSProxyAndVDiskEqualByteCounters) {
    Y_UNIT_TEST(MultiPut) {
        auto actor = new TInflightActorPut({10, 10}, 1000, 10);
        TestDSProxyAndVDiskEqualByteCounters(actor);
    }

    Y_UNIT_TEST(SinglePut) {
        auto actor = new TInflightActorPut({1, 1}, 1000);
        TestDSProxyAndVDiskEqualByteCounters(actor);
    }
}

#undef MAKE_BURST_TEST
