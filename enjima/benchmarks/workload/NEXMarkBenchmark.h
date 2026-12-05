//
// Created by mjasoria on 2026-12-03.
//

#ifndef ENJIMA_BENCHMARKS_NEXMARK_BENCHMARK_H
#define ENJIMA_BENCHMARKS_NEXMARK_BENCHMARK_H

#include "StreamingBenchmark.h"
#include "enjima/benchmarks/workload/functions/NEXMarkFunctions.h"
#include "enjima/benchmarks/workload/operators/InMemoryFixedRateNEXMarkAuctionSourceOperator.h"
#include "enjima/benchmarks/workload/operators/InMemoryFixedRateNEXMarkBidSourceOperator.h"
#include "enjima/benchmarks/workload/operators/InMemoryFixedRateNEXMarkPersonSourceOperator.h"
#include "enjima/operators/FilterOperator.h"
#include "enjima/operators/FixedEventTimeWindowJoinOperator.h"
#include "enjima/operators/FixedEventTimeWindowOperator.h"
#include "enjima/operators/GenericSinkOperator.h"
#include "enjima/operators/MapOperator.h"
#include "enjima/operators/SlidingEventTimeWindowOperator.h"
#include "enjima/runtime/StreamingJob.h"

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace enjima::benchmarks::workload {
    enum class NEXMarkQuery {
        kQ1CurrencyConversion,
        kQ2Selection,
        kQ5HotItems,
        kQ5MultiStageNS,
        kQ8MonitorNewUsers,
        kQ8NS
    };

    template<typename Duration>
    using LatencyTrackingNEXMarkBidSrcOpT = operators::LatencyTrackingSourceOperator<NEXMarkBidT, Duration>;
    template<typename Duration>
    using LatencyTrackingNEXMarkAuctionSrcOpT = operators::LatencyTrackingSourceOperator<NEXMarkAuctionT, Duration>;
    template<typename Duration>
    using LatencyTrackingNEXMarkPersonSrcOpT = operators::LatencyTrackingSourceOperator<NEXMarkPersonT, Duration>;

    template<typename Duration>
    using FixedRateNEXMarkBidSrcOpT = enjima::workload::operators::InMemoryFixedRateNEXMarkBidSourceOperator<Duration>;
    template<typename Duration>
    using FixedRateNEXMarkAuctionSrcOpT =
            enjima::workload::operators::InMemoryFixedRateNEXMarkAuctionSourceOperator<Duration>;
    template<typename Duration>
    using FixedRateNEXMarkPersonSrcOpT =
            enjima::workload::operators::InMemoryFixedRateNEXMarkPersonSourceOperator<Duration>;

    template<typename Duration = std::chrono::milliseconds>
    class NEXMarkBenchmark : public StreamingBenchmark {
    public:
        explicit NEXMarkBenchmark(NEXMarkQuery queryType = NEXMarkQuery::kQ1CurrencyConversion);

        void SetUpPipeline(uint64_t latencyRecEmitPeriodMs, uint64_t maxInputRate, bool generateWithEmit,
                bool useProcessingLatency) override;
        void RunBenchmark(uint64_t durationInSec) override;

        void SetTargetAuctionIds(std::unordered_set<uint32_t> targetAuctionIds);
        void SetSkipFactor(uint32_t skipFactor);
        void SetWindowParameters(std::chrono::milliseconds windowSize, std::chrono::milliseconds windowSlide);
        void SetQ8WindowSize(std::chrono::milliseconds windowSize);

    private:
        static constexpr uint32_t kDefaultQ2SkipFactor = 123;
        static constexpr uint32_t kDefaultEventCacheSize = 1'000'000;

        template<typename T>
            requires std::is_base_of_v<LatencyTrackingNEXMarkBidSrcOpT<Duration>, T>
        void SetupQ1Pipeline(std::unique_ptr<T>& uPtrSrcOp, runtime::StreamingJob* const& benchmarkStreamingJob,
                const std::string& jobIdSuffixStr);

        template<typename T>
            requires std::is_base_of_v<LatencyTrackingNEXMarkBidSrcOpT<Duration>, T>
        void SetupQ2Pipeline(std::unique_ptr<T>& uPtrSrcOp, runtime::StreamingJob* const& benchmarkStreamingJob,
                const std::string& jobIdSuffixStr);

        template<typename T>
            requires std::is_base_of_v<LatencyTrackingNEXMarkBidSrcOpT<Duration>, T>
        void SetupQ5Pipeline(std::unique_ptr<T>& uPtrSrcOp, runtime::StreamingJob* const& benchmarkStreamingJob,
                const std::string& jobIdSuffixStr);

        template<typename T>
            requires std::is_base_of_v<LatencyTrackingNEXMarkBidSrcOpT<Duration>, T>
        void SetupQ5NSPipeline(std::unique_ptr<T>& uPtrSrcOp, runtime::StreamingJob* const& benchmarkStreamingJob,
                const std::string& jobIdSuffixStr);

        template<typename TBidSrc, typename TAuctionSrc>
            requires std::is_base_of_v<LatencyTrackingNEXMarkBidSrcOpT<Duration>, TBidSrc> &&
                     std::is_base_of_v<LatencyTrackingNEXMarkAuctionSrcOpT<Duration>, TAuctionSrc>
        void SetupQ8NSPipeline(std::unique_ptr<TBidSrc>& uPtrBidSrcOp, std::unique_ptr<TAuctionSrc>& uPtrAuctionSrcOp,
                runtime::StreamingJob* const& benchmarkStreamingJob, const std::string& jobIdSuffixStr);

        template<typename TAuctionSrc, typename TPersonSrc>
            requires std::is_base_of_v<LatencyTrackingNEXMarkAuctionSrcOpT<Duration>, TAuctionSrc> &&
                     std::is_base_of_v<LatencyTrackingNEXMarkPersonSrcOpT<Duration>, TPersonSrc>
        void SetupQ8Pipeline(std::unique_ptr<TAuctionSrc>& uPtrAuctionSrcOp,
                std::unique_ptr<TPersonSrc>& uPtrPersonSrcOp, runtime::StreamingJob* const& benchmarkStreamingJob,
                const std::string& jobIdSuffixStr);

        const std::string kCurrencyMapOpName_ = "currencyConvert";
        const std::string kFilterOpName_ = "auctionFilter";
        const std::string kProjectOpName_ = "project";
        const std::string kWindowOpName_ = "slidingWindow";
        const std::string kSplitMapOpName_ = "splitMap";
        const std::string kWindowMaxOpName_ = "maxCountWindow";
        const std::string kJoinOpName_ = "windowJoin";
        const std::string kQ5FilterOpName_ = "maxFilter";

        NEXMarkQuery queryType_;
        std::unordered_set<uint32_t> targetAuctionIds_{};
        uint32_t q2SkipFactor_{kDefaultQ2SkipFactor};
        std::chrono::milliseconds q5WindowSize_{10000};
        std::chrono::milliseconds q5WindowSlide_{2000};
        std::chrono::milliseconds q8WindowSize_{10000};

        std::vector<NEXMarkBidT> bidEventCache_{};
        std::vector<NEXMarkAuctionT> auctionEventCache_{};
        std::vector<NEXMarkPersonT> personEventCache_{};

        std::unordered_map<int, FixedRateNEXMarkBidSrcOpT<Duration>*> fixedRateBidSrcOpPtrMap_{};
        std::unordered_map<int, FixedRateNEXMarkAuctionSrcOpT<Duration>*> fixedRateAuctionSrcOpPtrMap_{};
        std::unordered_map<int, FixedRateNEXMarkPersonSrcOpT<Duration>*> fixedRatePersonSrcOpPtrMap_{};
    };
}// namespace enjima::benchmarks::workload

#include "NEXMarkBenchmark.tpp"

#endif//ENJIMA_BENCHMARKS_NEXMARK_BENCHMARK_H
