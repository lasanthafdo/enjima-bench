//
// Created by mjasoria on 2026-12-03.
//

#ifndef ENJIMA_BENCHMARKS_NEXMARK_BENCHMARK_TPP
#define ENJIMA_BENCHMARKS_NEXMARK_BENCHMARK_TPP

#include "enjima/benchmarks/workload/WorkloadException.h"

namespace enjima::benchmarks::workload {
    template<typename Duration>
    NEXMarkBenchmark<Duration>::NEXMarkBenchmark(const NEXMarkQuery queryType)
        : StreamingBenchmark(queryType == NEXMarkQuery::kQ1CurrencyConversion ? "nexmarkq1"
                             : queryType == NEXMarkQuery::kQ2Selection        ? "nexmarkq2"
                             : queryType == NEXMarkQuery::kQ5HotItems         ? "nexmarkq5"
                             : queryType == NEXMarkQuery::kQ5MultiStageNS     ? "nexmarkq5ns"
                             : queryType == NEXMarkQuery::kQ8NS               ? "nexmarkq8ns"
                                                                              : "nexmarkq8"),
          queryType_(queryType)
    {
    }

    template<typename Duration>
    void NEXMarkBenchmark<Duration>::SetTargetAuctionIds(std::unordered_set<uint32_t> targetAuctionIds)
    {
        targetAuctionIds_ = std::move(targetAuctionIds);
    }

    template<typename Duration>
    void NEXMarkBenchmark<Duration>::SetSkipFactor(const uint32_t skipFactor)
    {
        if (skipFactor == 0) {
            throw WorkloadException("NEXMark Q2 skipFactor must be > 0.");
        }
        q2SkipFactor_ = skipFactor;
    }

    template<typename Duration>
    void NEXMarkBenchmark<Duration>::SetWindowParameters(const std::chrono::milliseconds windowSize,
            const std::chrono::milliseconds windowSlide)
    {
        q5WindowSize_ = windowSize;
        q5WindowSlide_ = windowSlide;
    }

    template<typename Duration>
    void NEXMarkBenchmark<Duration>::SetQ8WindowSize(const std::chrono::milliseconds windowSize)
    {
        q8WindowSize_ = windowSize;
    }

    template<typename Duration>
    template<typename T>
        requires std::is_base_of_v<LatencyTrackingNEXMarkBidSrcOpT<Duration>, T>
    void NEXMarkBenchmark<Duration>::SetupQ1Pipeline(std::unique_ptr<T>& uPtrSrcOp,
            runtime::StreamingJob* const& benchmarkStreamingJob, const std::string& jobIdSuffixStr)
    {
        using Q1MapFuncT = enjima::workload::functions::NEXMarkCurrencyConvertFunction;
        using Q1SinkFuncT = enjima::workload::functions::NEXMarkGenericNoOpSinkFunction<NEXMarkQ1ConvertedBidT>;

        auto mapOpId = this->executionEngine_->GetNextOperatorId();
        auto uPtrMapOp =
                std::make_unique<enjima::operators::MapOperator<NEXMarkBidT, NEXMarkQ1ConvertedBidT, Q1MapFuncT>>(
                        mapOpId, GetSuffixedOperatorName(this->kCurrencyMapOpName_, jobIdSuffixStr), Q1MapFuncT{});

        auto sinkOpId = this->executionEngine_->GetNextOperatorId();
        auto uPtrSinkOp =
                std::make_unique<enjima::operators::GenericSinkOperator<NEXMarkQ1ConvertedBidT, Q1SinkFuncT, Duration>>(
                        sinkOpId, GetSuffixedOperatorName(this->sinkOpName_, jobIdSuffixStr), Q1SinkFuncT{});

        auto srcOpId = uPtrSrcOp->GetOperatorId();
        benchmarkStreamingJob->AddOperator(std::move(uPtrSrcOp));
        benchmarkStreamingJob->AddOperator(std::move(uPtrMapOp), srcOpId);
        benchmarkStreamingJob->AddOperator(std::move(uPtrSinkOp), mapOpId);
    }

    template<typename Duration>
    template<typename T>
        requires std::is_base_of_v<LatencyTrackingNEXMarkBidSrcOpT<Duration>, T>
    void NEXMarkBenchmark<Duration>::SetupQ2Pipeline(std::unique_ptr<T>& uPtrSrcOp,
            runtime::StreamingJob* const& benchmarkStreamingJob, const std::string& jobIdSuffixStr)
    {
        using Q2ProjFuncT = enjima::workload::functions::NEXMarkQ2ProjectFunction;
        using Q2SinkFuncT = enjima::workload::functions::NEXMarkGenericNoOpSinkFunction<NEXMarkQ2ProjectedBidT>;

        auto filterOpId = this->executionEngine_->GetNextOperatorId();
        std::unique_ptr<operators::StreamingOperator> uPtrFilterOp;
        if (!targetAuctionIds_.empty()) {
            auto filterFn = [this](const NEXMarkBidT& bidEvent) {
                return targetAuctionIds_.contains(bidEvent.GetAuctionId());
            };
            uPtrFilterOp = std::make_unique<operators::FilterOperator<NEXMarkBidT, decltype(filterFn)>>(
                    filterOpId, GetSuffixedOperatorName(this->kFilterOpName_, jobIdSuffixStr), filterFn);
        }
        else if (q2SkipFactor_ == kDefaultQ2SkipFactor) {
            auto filterFn = [](const NEXMarkBidT& bid) { return (bid.GetAuctionId() % kDefaultQ2SkipFactor) == 0; };
            uPtrFilterOp = std::make_unique<operators::FilterOperator<NEXMarkBidT, decltype(filterFn)>>(
                    filterOpId, GetSuffixedOperatorName(this->kFilterOpName_, jobIdSuffixStr), filterFn);
        }
        else {
            const auto skip = q2SkipFactor_;
            auto filterFn = [skip](const NEXMarkBidT& bid) { return (bid.GetAuctionId() % skip) == 0; };
            uPtrFilterOp = std::make_unique<operators::FilterOperator<NEXMarkBidT, decltype(filterFn)>>(
                    filterOpId, GetSuffixedOperatorName(this->kFilterOpName_, jobIdSuffixStr), filterFn);
        }

        auto projOpId = this->executionEngine_->GetNextOperatorId();
        auto uPtrProjOp =
                std::make_unique<operators::MapOperator<NEXMarkBidT, NEXMarkQ2ProjectedBidT, Q2ProjFuncT>>(
                        projOpId, GetSuffixedOperatorName(this->kProjectOpName_, jobIdSuffixStr), Q2ProjFuncT{});

        auto sinkOpId = this->executionEngine_->GetNextOperatorId();
        auto uPtrSinkOp =
                std::make_unique<operators::GenericSinkOperator<NEXMarkQ2ProjectedBidT, Q2SinkFuncT, Duration>>(
                        sinkOpId, GetSuffixedOperatorName(this->sinkOpName_, jobIdSuffixStr), Q2SinkFuncT{});

        auto srcOpId = uPtrSrcOp->GetOperatorId();
        benchmarkStreamingJob->AddOperator(std::move(uPtrSrcOp));
        benchmarkStreamingJob->AddOperator(std::move(uPtrFilterOp), srcOpId);
        benchmarkStreamingJob->AddOperator(std::move(uPtrProjOp), filterOpId);
        benchmarkStreamingJob->AddOperator(std::move(uPtrSinkOp), projOpId);
    }

    template<typename Duration>
    template<typename T>
        requires std::is_base_of_v<LatencyTrackingNEXMarkBidSrcOpT<Duration>, T>
    void NEXMarkBenchmark<Duration>::SetupQ5Pipeline(std::unique_ptr<T>& uPtrSrcOp,
            runtime::StreamingJob* const& benchmarkStreamingJob, const std::string& jobIdSuffixStr)
    {
        using Q5AggFuncT = api::MergeableKeyedAggregateFunction<NEXMarkBidT, NEXMarkQ5WinEmitT>;
        using Q5SinkFuncT = enjima::workload::functions::NEXMarkGenericNoOpSinkFunction<NEXMarkQ5WinEmitT>;

        auto windowOpId = this->executionEngine_->GetNextOperatorId();
        auto uPtrWindowOp = std::make_unique<
                operators::SlidingEventTimeWindowOperator<NEXMarkBidT, NEXMarkQ5WinEmitT, Q5AggFuncT>>(
                windowOpId, GetSuffixedOperatorName(this->kWindowOpName_, jobIdSuffixStr), Q5AggFuncT{}, q5WindowSize_,
                q5WindowSlide_);

        auto sinkOpId = this->executionEngine_->GetNextOperatorId();
        auto uPtrSinkOp =
                std::make_unique<operators::GenericSinkOperator<NEXMarkQ5WinEmitT, Q5SinkFuncT, Duration>>(
                        sinkOpId, GetSuffixedOperatorName(this->sinkOpName_, jobIdSuffixStr), Q5SinkFuncT{});

        auto srcOpId = uPtrSrcOp->GetOperatorId();
        benchmarkStreamingJob->AddOperator(std::move(uPtrSrcOp));
        benchmarkStreamingJob->AddOperator(std::move(uPtrWindowOp), srcOpId);
        benchmarkStreamingJob->AddOperator(std::move(uPtrSinkOp), windowOpId);
    }

    template<typename Duration>
    template<typename T>
        requires std::is_base_of_v<LatencyTrackingNEXMarkBidSrcOpT<Duration>, T>
    void NEXMarkBenchmark<Duration>::SetupQ5NSPipeline(std::unique_ptr<T>& uPtrSrcOp,
            runtime::StreamingJob* const& benchmarkStreamingJob, const std::string& jobIdSuffixStr)
    {
        using Q5ProjFuncT = enjima::workload::functions::NEXMarkQ5ProjectFunction;
        using Q5Win1AggFuncT = api::MergeableKeyedAggregateFunction<NEXMarkProjectedBidT, NEXMarkQ5WinEmitT>;
        using Q5SplitFuncT = enjima::workload::functions::NEXMarkQ5WinEmitIdentMapFunction;
        using Q5Win2MaxCountAggFuncT = enjima::workload::functions::NEXMarkQ5MaxCountAggFunction;
        using Q5WinKeyExtT = enjima::workload::functions::NEXMarkQ5WinKeyExtractFunction;
        using Q5MaxKeyExtT = enjima::workload::functions::NEXMarkQ5MaxKeyExtractFunction;
        using Q5JoinFuncT = enjima::workload::functions::NEXMarkQ5EquiJoinFunction;
        using Q5SinkFuncT = enjima::workload::functions::NEXMarkGenericNoOpSinkFunction<NEXMarkQ5JoinEmitT>;

        auto projOpId = this->executionEngine_->GetNextOperatorId();
        auto uPtrProjOp =
                std::make_unique<operators::MapOperator<NEXMarkBidT, NEXMarkProjectedBidT, Q5ProjFuncT>>(
                        projOpId, GetSuffixedOperatorName(this->kProjectOpName_, jobIdSuffixStr), Q5ProjFuncT{});

        auto window1OpId = this->executionEngine_->GetNextOperatorId();
        auto uPtrWindowOp = std::make_unique<operators::SlidingEventTimeWindowOperator<NEXMarkProjectedBidT,
                NEXMarkQ5WinEmitT, Q5Win1AggFuncT>>(window1OpId,
                GetSuffixedOperatorName(this->kWindowOpName_, jobIdSuffixStr), Q5Win1AggFuncT{}, q5WindowSize_,
                q5WindowSlide_);

        // 2-output identity fan-out from single-output slidingWindow to maxCountWindow and windowJoin
        auto splitOpId = this->executionEngine_->GetNextOperatorId();
        auto uPtrSplitOp =
                std::make_unique<operators::MapOperator<NEXMarkQ5WinEmitT, NEXMarkQ5WinEmitT, Q5SplitFuncT, 2>>(
                        splitOpId, GetSuffixedOperatorName(this->kSplitMapOpName_, jobIdSuffixStr), Q5SplitFuncT{});

        auto window2MaxCountOpId = this->executionEngine_->GetNextOperatorId();
        auto uPtrMaxCountWinOp = std::make_unique<operators::FixedEventTimeWindowOperator<NEXMarkQ5WinEmitT,
                NEXMarkQ5MaxCountEmitT, true, Q5Win2MaxCountAggFuncT>>(window2MaxCountOpId,
                GetSuffixedOperatorName(this->kWindowMaxOpName_, jobIdSuffixStr), Q5Win2MaxCountAggFuncT{},
                q5WindowSlide_);

        auto joinOpId = this->executionEngine_->GetNextOperatorId();
        auto uPtrJoinOp = std::make_unique<operators::FixedEventTimeWindowJoinOperator<NEXMarkQ5WinEmitT,
                NEXMarkQ5MaxCountEmitT, uint64_t, Q5WinKeyExtT, Q5MaxKeyExtT, NEXMarkQ5JoinEmitT, Q5JoinFuncT>>(
                joinOpId, GetSuffixedOperatorName(this->kJoinOpName_, jobIdSuffixStr), Q5WinKeyExtT{}, Q5MaxKeyExtT{},
                Q5JoinFuncT{}, q5WindowSlide_);

        auto filterOpId = this->executionEngine_->GetNextOperatorId();
        auto filterFn = [](const NEXMarkQ5JoinEmitT& joinEvent) {
            return joinEvent.GetCount() == joinEvent.GetMaxCount();
        };
        auto uPtrFilterOp = std::make_unique<operators::FilterOperator<NEXMarkQ5JoinEmitT, decltype(filterFn)>>(
                filterOpId, GetSuffixedOperatorName(this->kQ5FilterOpName_, jobIdSuffixStr), filterFn);

        auto sinkOpId = this->executionEngine_->GetNextOperatorId();
        auto uPtrSinkOp =
                std::make_unique<operators::GenericSinkOperator<NEXMarkQ5JoinEmitT, Q5SinkFuncT, Duration>>(
                        sinkOpId, GetSuffixedOperatorName(this->sinkOpName_, jobIdSuffixStr), Q5SinkFuncT{});

        auto srcOpId = uPtrSrcOp->GetOperatorId();
        benchmarkStreamingJob->AddOperator(std::move(uPtrSrcOp));
        benchmarkStreamingJob->AddOperator(std::move(uPtrProjOp), srcOpId);
        benchmarkStreamingJob->AddOperator(std::move(uPtrWindowOp), projOpId);
        benchmarkStreamingJob->AddOperator(std::move(uPtrSplitOp), window1OpId);
        benchmarkStreamingJob->AddOperator(std::move(uPtrMaxCountWinOp), splitOpId);
        benchmarkStreamingJob->AddOperator(std::move(uPtrJoinOp), std::make_pair(splitOpId, window2MaxCountOpId));
        benchmarkStreamingJob->AddOperator(std::move(uPtrFilterOp), joinOpId);
        benchmarkStreamingJob->AddOperator(std::move(uPtrSinkOp), filterOpId);
    }

    template<typename Duration>
    template<typename TBidSrc, typename TAuctionSrc>
        requires std::is_base_of_v<LatencyTrackingNEXMarkBidSrcOpT<Duration>, TBidSrc> &&
                 std::is_base_of_v<LatencyTrackingNEXMarkAuctionSrcOpT<Duration>, TAuctionSrc>
    void NEXMarkBenchmark<Duration>::SetupQ8NSPipeline(std::unique_ptr<TBidSrc>& uPtrBidSrcOp,
            std::unique_ptr<TAuctionSrc>& uPtrAuctionSrcOp, runtime::StreamingJob* const& benchmarkStreamingJob,
            const std::string& jobIdSuffixStr)
    {
        using BidKeyExtT = enjima::workload::functions::NEXMarkBidAuctionIdKeyExtractFunction;
        using AuctionKeyT = enjima::workload::functions::NEXMarkAuctionIdKeyExtractFunction;
        using Q8JoinFuncT = enjima::workload::functions::NEXMarkQ8NSJoinFunction;
        using Q8SinkFuncT = enjima::workload::functions::NEXMarkGenericNoOpSinkFunction<NEXMarkQ8NSJoinEmitT>;

        auto joinOpId = this->executionEngine_->GetNextOperatorId();
        auto uPtrJoinOp = std::make_unique<operators::FixedEventTimeWindowJoinOperator<NEXMarkBidT,
                NEXMarkAuctionT, uint32_t, BidKeyExtT, AuctionKeyT, NEXMarkQ8NSJoinEmitT, Q8JoinFuncT>>(joinOpId,
                GetSuffixedOperatorName(this->kJoinOpName_, jobIdSuffixStr), BidKeyExtT{}, AuctionKeyT{}, Q8JoinFuncT{},
                q8WindowSize_);

        auto sinkOpId = this->executionEngine_->GetNextOperatorId();
        auto uPtrSinkOp =
                std::make_unique<operators::GenericSinkOperator<NEXMarkQ8NSJoinEmitT, Q8SinkFuncT, Duration>>(
                        sinkOpId, GetSuffixedOperatorName(this->sinkOpName_, jobIdSuffixStr), Q8SinkFuncT{});

        auto bidSrcOpId = uPtrBidSrcOp->GetOperatorId();
        auto auctionSrcOpId = uPtrAuctionSrcOp->GetOperatorId();

        benchmarkStreamingJob->AddOperator(std::move(uPtrBidSrcOp));
        benchmarkStreamingJob->AddOperator(std::move(uPtrAuctionSrcOp));
        benchmarkStreamingJob->AddOperator(std::move(uPtrJoinOp), std::make_pair(bidSrcOpId, auctionSrcOpId));
        benchmarkStreamingJob->AddOperator(std::move(uPtrSinkOp), joinOpId);
    }

    template<typename Duration>
    template<typename TAuctionSrc, typename TPersonSrc>
        requires std::is_base_of_v<LatencyTrackingNEXMarkAuctionSrcOpT<Duration>, TAuctionSrc> &&
                 std::is_base_of_v<LatencyTrackingNEXMarkPersonSrcOpT<Duration>, TPersonSrc>
    void NEXMarkBenchmark<Duration>::SetupQ8Pipeline(std::unique_ptr<TAuctionSrc>& uPtrAuctionSrcOp,
            std::unique_ptr<TPersonSrc>& uPtrPersonSrcOp, runtime::StreamingJob* const& benchmarkStreamingJob,
            const std::string& jobIdSuffixStr)
    {
        using PersonKeyExtT = enjima::workload::functions::NEXMarkPersonIdKeyExtractFunction;
        using AuctionKeyT = enjima::workload::functions::NEXMarkAuctionSellerIdKeyExtractFunction;
        using Q8JoinFuncT = enjima::workload::functions::NEXMarkQ8AuctionPersonJoinFunction;
        using Q8SinkFuncT = enjima::workload::functions::NEXMarkGenericNoOpSinkFunction<NEXMarkQ8JoinEmitT>;

        auto joinOpId = this->executionEngine_->GetNextOperatorId();
        auto uPtrJoinOp = std::make_unique<operators::FixedEventTimeWindowJoinOperator<NEXMarkAuctionT,
                NEXMarkPersonT, uint32_t, AuctionKeyT, PersonKeyExtT, NEXMarkQ8JoinEmitT, Q8JoinFuncT>>(joinOpId,
                GetSuffixedOperatorName(this->kJoinOpName_, jobIdSuffixStr), AuctionKeyT{}, PersonKeyExtT{},
                Q8JoinFuncT{}, q8WindowSize_);

        auto sinkOpId = this->executionEngine_->GetNextOperatorId();
        auto uPtrSinkOp =
                std::make_unique<operators::GenericSinkOperator<NEXMarkQ8JoinEmitT, Q8SinkFuncT, Duration>>(
                        sinkOpId, GetSuffixedOperatorName(this->sinkOpName_, jobIdSuffixStr), Q8SinkFuncT{});

        auto auctionSrcOpId = uPtrAuctionSrcOp->GetOperatorId();
        auto personSrcOpId = uPtrPersonSrcOp->GetOperatorId();

        benchmarkStreamingJob->AddOperator(std::move(uPtrAuctionSrcOp));
        benchmarkStreamingJob->AddOperator(std::move(uPtrPersonSrcOp));
        benchmarkStreamingJob->AddOperator(std::move(uPtrJoinOp), std::make_pair(auctionSrcOpId, personSrcOpId));
        benchmarkStreamingJob->AddOperator(std::move(uPtrSinkOp), joinOpId);
    }

    template<typename Duration>
    void NEXMarkBenchmark<Duration>::SetUpPipeline(uint64_t latencyRecEmitPeriodMs, uint64_t maxInputRate,
            const bool generateWithEmit, const bool useProcessingLatency)
    {
        if (generateWithEmit) {
            throw WorkloadException("Generate with emit mode is not supported for NEXMark benchmark.");
        }

        bidEventCache_.clear();
        auctionEventCache_.clear();
        personEventCache_.clear();
        fixedRateBidSrcOpPtrMap_.clear();
        fixedRateAuctionSrcOpPtrMap_.clear();
        fixedRatePersonSrcOpPtrMap_.clear();

        uint64_t q8nsBidRate = 0;
        uint64_t q8nsAuctionRate = 0;
        uint64_t q8PersonRate = 0;
        uint64_t q8AuctionRate = 0;
        if (queryType_ == NEXMarkQuery::kQ8NS) {
            q8nsBidRate = static_cast<uint64_t>(static_cast<double>(maxInputRate) * 0.9);
            q8nsAuctionRate = maxInputRate - q8nsBidRate;
            if ((q8nsBidRate / 1000) != 9 * (q8nsAuctionRate / 1000)) {
                spdlog::warn("NEXMark Q8NS input rate {} truncates to skewed per-ms rates (bid={}/ms, auction={}/ms); "
                             "use a multiple of 10000 for exact 9:1 join alignment.",
                        maxInputRate, q8nsBidRate / 1000, q8nsAuctionRate / 1000);
            }
        }
        else if (queryType_ == NEXMarkQuery::kQ8MonitorNewUsers) {
            q8PersonRate = static_cast<uint64_t>(static_cast<double>(maxInputRate) * 0.25);
            q8AuctionRate = maxInputRate - q8PersonRate;
            if ((q8AuctionRate / 1000) != 3 * (q8PersonRate / 1000)) {
                spdlog::warn("NEXMark Q8 input rate {} truncates to skewed per-ms rates (person={}/ms, auction={}/ms); "
                             "use a multiple of 4000 for exact 1:3 join alignment.",
                        maxInputRate, q8PersonRate / 1000, q8AuctionRate / 1000);
            }
        }

        auto jobIdSuffix = 0;
        for (const auto& benchmarkStreamingJob: benchmarkStreamingJobs_) {
            auto jobIdSuffixStr = std::to_string(++jobIdSuffix);

            if (queryType_ == NEXMarkQuery::kQ8NS) {
                const auto bidReservoirCapacity = static_cast<uint64_t>(this->srcReservoirCapacity_ * 0.9);
                const auto auctionReservoirCapacity = this->srcReservoirCapacity_ - bidReservoirCapacity;
                constexpr uint32_t kQ8NSBidCacheSize = (kDefaultEventCacheSize * 9) / 10;
                constexpr uint32_t kQ8NSAuctionCacheSize = kDefaultEventCacheSize - kQ8NSBidCacheSize;

                operators::OperatorID bidSrcOpId = executionEngine_->GetNextOperatorId();
                auto uPtrBidSrcOp = std::make_unique<FixedRateNEXMarkBidSrcOpT<Duration>>(bidSrcOpId,
                        GetSuffixedOperatorName(srcOpName_, jobIdSuffixStr), latencyRecEmitPeriodMs, q8nsBidRate,
                        bidReservoirCapacity, this->minInputRate_, this->stepSize_, this->shiftIntervalMs_,
                        useProcessingLatency);
                uPtrBidSrcOp->PopulateEventCache(kQ8NSBidCacheSize,
                        functions::NEXMarkGeneratorConfig::BidAndAuctionOnly(), &bidEventCache_);
                fixedRateBidSrcOpPtrMap_.emplace(jobIdSuffix, uPtrBidSrcOp.get());

                operators::OperatorID auctionSrcOpId = executionEngine_->GetNextOperatorId();
                auto uPtrAuctionSrcOp = std::make_unique<FixedRateNEXMarkAuctionSrcOpT<Duration>>(auctionSrcOpId,
                        GetSuffixedOperatorName(srcOpName_, jobIdSuffixStr) + "_auction", latencyRecEmitPeriodMs,
                        q8nsAuctionRate, auctionReservoirCapacity, this->minInputRate_, this->stepSize_,
                        this->shiftIntervalMs_, useProcessingLatency);
                uPtrAuctionSrcOp->PopulateEventCache(kQ8NSAuctionCacheSize,
                        functions::NEXMarkGeneratorConfig::BidAndAuctionOnly(), &auctionEventCache_);
                fixedRateAuctionSrcOpPtrMap_.emplace(jobIdSuffix, uPtrAuctionSrcOp.get());

                SetupQ8NSPipeline(uPtrBidSrcOp, uPtrAuctionSrcOp, benchmarkStreamingJob, jobIdSuffixStr);
            }
            else if (queryType_ == NEXMarkQuery::kQ8MonitorNewUsers) {
                const auto personReservoirCapacity = static_cast<uint64_t>(this->srcReservoirCapacity_ * 0.25);
                const auto auctionReservoirCapacity = this->srcReservoirCapacity_ - personReservoirCapacity;
                constexpr uint32_t kQ8PersonCacheSize = kDefaultEventCacheSize / 4;
                constexpr uint32_t kQ8AuctionCacheSize = kDefaultEventCacheSize - kQ8PersonCacheSize;

                auto personSrcOpId = executionEngine_->GetNextOperatorId();
                auto uPtrPersonSrcOp = std::make_unique<FixedRateNEXMarkPersonSrcOpT<Duration>>(personSrcOpId,
                        GetSuffixedOperatorName(srcOpName_, jobIdSuffixStr), latencyRecEmitPeriodMs, q8PersonRate,
                        personReservoirCapacity, this->minInputRate_, this->stepSize_, this->shiftIntervalMs_,
                        useProcessingLatency);
                uPtrPersonSrcOp->PopulateEventCache(kQ8PersonCacheSize,
                        functions::NEXMarkGeneratorConfig::PersonAndAuctionOnly(), &personEventCache_);
                fixedRatePersonSrcOpPtrMap_.emplace(jobIdSuffix, uPtrPersonSrcOp.get());

                auto auctionSrcOpId = executionEngine_->GetNextOperatorId();
                auto uPtrAuctionSrcOp = std::make_unique<FixedRateNEXMarkAuctionSrcOpT<Duration>>(auctionSrcOpId,
                        GetSuffixedOperatorName(srcOpName_, jobIdSuffixStr) + "_auction", latencyRecEmitPeriodMs,
                        q8AuctionRate, auctionReservoirCapacity, this->minInputRate_, this->stepSize_,
                        this->shiftIntervalMs_, useProcessingLatency);
                uPtrAuctionSrcOp->PopulateEventCache(kQ8AuctionCacheSize,
                        functions::NEXMarkGeneratorConfig::PersonAndAuctionOnly(), &auctionEventCache_);
                fixedRateAuctionSrcOpPtrMap_.emplace(jobIdSuffix, uPtrAuctionSrcOp.get());

                SetupQ8Pipeline(uPtrAuctionSrcOp, uPtrPersonSrcOp, benchmarkStreamingJob, jobIdSuffixStr);
            }
            else {
                auto srcOpId = executionEngine_->GetNextOperatorId();
                auto uPtrSrcOp = std::make_unique<FixedRateNEXMarkBidSrcOpT<Duration>>(srcOpId,
                        GetSuffixedOperatorName(srcOpName_, jobIdSuffixStr), latencyRecEmitPeriodMs, maxInputRate,
                        this->srcReservoirCapacity_, this->minInputRate_, this->stepSize_, this->shiftIntervalMs_,
                        useProcessingLatency);
                uPtrSrcOp->PopulateEventCache(kDefaultEventCacheSize, {}, &bidEventCache_);
                fixedRateBidSrcOpPtrMap_.emplace(jobIdSuffix, uPtrSrcOp.get());

                switch (queryType_) {
                    case NEXMarkQuery::kQ1CurrencyConversion:
                        SetupQ1Pipeline(uPtrSrcOp, benchmarkStreamingJob, jobIdSuffixStr);
                        break;
                    case NEXMarkQuery::kQ2Selection:
                        SetupQ2Pipeline(uPtrSrcOp, benchmarkStreamingJob, jobIdSuffixStr);
                        break;
                    case NEXMarkQuery::kQ5HotItems:
                        SetupQ5Pipeline(uPtrSrcOp, benchmarkStreamingJob, jobIdSuffixStr);
                        break;
                    case NEXMarkQuery::kQ5MultiStageNS:
                        SetupQ5NSPipeline(uPtrSrcOp, benchmarkStreamingJob, jobIdSuffixStr);
                        break;
                    default:
                        throw WorkloadException("Unsupported or unimplemented query type for NEXMark benchmark.");
                }
            }

            if (this->schedulingMode_ == runtime::SchedulingMode::kThreadBased) {
                benchmarkStreamingJob->SetProcessingMode(this->processingMode_);
            }
        }
    }

    template<typename Duration>
    void NEXMarkBenchmark<Duration>::RunBenchmark(const uint64_t durationInSec)
    {
        spdlog::info("Starting benchmark : {}", this->GetBenchmarkName());
        for (const auto& benchmarkStreamingJob: benchmarkStreamingJobs_) {
            this->queryIds_.emplace_back(this->executionEngine_->Submit(*benchmarkStreamingJob));
        }
        this->startTime_ = std::chrono::time_point_cast<std::chrono::microseconds>(std::chrono::system_clock::now());
        std::this_thread::sleep_for(std::chrono::seconds(durationInSec));
        try {
            for (const auto& jobId: queryIds_) {
                this->executionEngine_->Cancel(jobId, std::chrono::seconds{20});
            }
        }
        catch (const runtime::CancellationException& e) {
            spdlog::error("Could not gracefully cancel job: {}", e.what());
            for (const auto& queryIdPtrEntry: fixedRateBidSrcOpPtrMap_) {
                queryIdPtrEntry.second->CancelEventGeneration();
            }
            for (const auto& queryIdPtrEntry: fixedRateAuctionSrcOpPtrMap_) {
                queryIdPtrEntry.second->CancelEventGeneration();
            }
            for (const auto& queryIdPtrEntry: fixedRatePersonSrcOpPtrMap_) {
                queryIdPtrEntry.second->CancelEventGeneration();
            }
        }
        endTime_ = std::chrono::time_point_cast<std::chrono::microseconds>(std::chrono::system_clock::now());
        spdlog::info("Stopped benchmark : {}", this->GetBenchmarkName());
    }
}// namespace enjima::benchmarks::workload

#endif//ENJIMA_BENCHMARKS_NEXMARK_BENCHMARK_TPP
