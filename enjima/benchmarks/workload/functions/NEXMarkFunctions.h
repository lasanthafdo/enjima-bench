//
// Created by mjasoria on 2026-12-03.
//

#ifndef ENJIMA_BENCHMARKS_NEXMARK_FUNCTIONS_H
#define ENJIMA_BENCHMARKS_NEXMARK_FUNCTIONS_H

#include "ankerl/unordered_dense.h"
#include "enjima/api/JoinFunction.h"
#include "enjima/api/KeyExtractionFunction.h"
#include "enjima/api/KeyedAggregateFunction.h"
#include "enjima/api/MapFunction.h"
#include "enjima/api/MergeableKeyedAggregateFunction.h"
#include "enjima/api/SinkFunction.h"
#include "enjima/api/data_types/NEXMarkAuctionEvent.h"
#include "enjima/api/data_types/NEXMarkBidEvent.h"
#include "enjima/api/data_types/NEXMarkInterimEventTypes.h"
#include "enjima/api/data_types/NEXMarkPersonEvent.h"
#include "enjima/core/Record.h"
#include "enjima/runtime/RuntimeUtil.h"

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <new>
#include <vector>

using NEXMarkBidT = enjima::api::data_types::NEXMarkBidEvent;
using NEXMarkAuctionT = enjima::api::data_types::NEXMarkAuctionEvent;
using NEXMarkPersonT = enjima::api::data_types::NEXMarkPersonEvent;
using NEXMarkQ1ConvertedBidT = enjima::api::data_types::NEXMarkQ1ConvertedBidEvent;
using NEXMarkQ2ProjectedBidT = enjima::api::data_types::NEXMarkQ2ProjectedBidEvent;
using NEXMarkProjectedBidT = enjima::api::data_types::NEXMarkProjectedBidEvent;
using NEXMarkQ5WinEmitT = enjima::api::data_types::NEXMarkQ5WinEmitEvent;
using NEXMarkQ5MaxCountEmitT = enjima::api::data_types::NEXMarkQ5MaxCountEmitEvent;
using NEXMarkQ5JoinEmitT = enjima::api::data_types::NEXMarkQ5JoinEmitEvent;
using NEXMarkQ8NSJoinEmitT = enjima::api::data_types::NEXMarkQ8NSJoinEmitEvent;
using NEXMarkQ8JoinEmitT = enjima::api::data_types::NEXMarkQ8JoinEmitEvent;

namespace enjima::workload::functions {
    class NEXMarkPersonGenFunc {
    public:
        void Init(const std::vector<NEXMarkPersonT>* eventCachePtr)
        {
            eventCachePtr_ = eventCachePtr;
            cacheIterator_ = eventCachePtr_->cbegin();
            personIdOffset_ = 0;
        }

        void operator()(size_t numRecordsToWrite, uint64_t currentTimeMs,
                enjima::core::Record<NEXMarkPersonT>* writeBuffer, size_t numLatencyRecordsWritten)
        {
            const auto cacheSize = static_cast<uint32_t>(eventCachePtr_->size());
            for (size_t i = numRecordsToWrite - numLatencyRecordsWritten; i > 0; --i) {
                if (cacheIterator_ == eventCachePtr_->cend()) {
                    cacheIterator_ = eventCachePtr_->cbegin();
                    personIdOffset_ += cacheSize;
                }
                if (personIdOffset_ == 0) {
                    auto personEvent = *cacheIterator_++;
                    personEvent.SetTimestamp(currentTimeMs);
                    new (writeBuffer++) enjima::core::Record<NEXMarkPersonT>(currentTimeMs, personEvent);
                }
                else {
                    const uint32_t newPersonId = (cacheIterator_++)->GetId() + personIdOffset_;
                    NEXMarkPersonT personEvent;
                    personEvent.SetIdAndName(newPersonId);
                    personEvent.SetTimestamp(currentTimeMs);
                    new (writeBuffer++) enjima::core::Record<NEXMarkPersonT>(currentTimeMs, personEvent);
                }
            }
        }

    private:
        const std::vector<NEXMarkPersonT>* eventCachePtr_{nullptr};
        std::vector<NEXMarkPersonT>::const_iterator cacheIterator_{};
        uint32_t personIdOffset_{0};
    };

    class NEXMarkAuctionGenFunc {
    public:
        void SetCacheMetadata(uint32_t numPeopleInCache)
        {
            numPeopleInCache_ = numPeopleInCache;
        }

        void Init(const std::vector<NEXMarkAuctionT>* eventCachePtr)
        {
            eventCachePtr_ = eventCachePtr;
            cacheIterator_ = eventCachePtr_->cbegin();
            auctionIdOffset_ = 0;
            personIdOffset_ = 0;
        }

        void operator()(size_t numRecordsToWrite, uint64_t currentTimeMs,
                enjima::core::Record<NEXMarkAuctionT>* writeBuffer, size_t numLatencyRecordsWritten)
        {
            const auto cacheSize = static_cast<uint32_t>(eventCachePtr_->size());
            for (size_t i = numRecordsToWrite - numLatencyRecordsWritten; i > 0; --i) {
                if (cacheIterator_ == eventCachePtr_->cend()) {
                    cacheIterator_ = eventCachePtr_->cbegin();
                    auctionIdOffset_ += cacheSize;
                    personIdOffset_ += numPeopleInCache_;
                }
                const auto& cachedEvent = *cacheIterator_++;
                NEXMarkAuctionT auctionEvent(cachedEvent.GetAuctionId() + auctionIdOffset_, cachedEvent.GetInitialBid(),
                        cachedEvent.GetReserve(), cachedEvent.GetSellerId() + personIdOffset_, currentTimeMs,
                        currentTimeMs + cachedEvent.GetExpires(), cachedEvent.GetCategory());
                new (writeBuffer++) enjima::core::Record<NEXMarkAuctionT>(currentTimeMs, auctionEvent);
            }
        }

    private:
        const std::vector<NEXMarkAuctionT>* eventCachePtr_{nullptr};
        std::vector<NEXMarkAuctionT>::const_iterator cacheIterator_{};
        uint32_t numPeopleInCache_{0};
        uint32_t auctionIdOffset_{0};
        uint32_t personIdOffset_{0};
    };

    class NEXMarkBidGenFunc {
    public:
        void SetCacheMetadata(uint32_t numAuctionsInCache)
        {
            numAuctionsInCache_ = numAuctionsInCache;
        }

        void Init(const std::vector<NEXMarkBidT>* eventCachePtr)
        {
            eventCachePtr_ = eventCachePtr;
            cacheIterator_ = eventCachePtr_->cbegin();
            auctionIdOffset_ = 0;
        }

        void operator()(size_t numRecordsToWrite, uint64_t currentTimeMs,
                enjima::core::Record<NEXMarkBidT>* writeBuffer, size_t numLatencyRecordsWritten)
        {
            for (size_t i = numRecordsToWrite - numLatencyRecordsWritten; i > 0; --i) {
                if (cacheIterator_ == eventCachePtr_->cend()) {
                    cacheIterator_ = eventCachePtr_->cbegin();
                    auctionIdOffset_ += numAuctionsInCache_;
                }
                const auto& cachedEvent = *cacheIterator_++;
                NEXMarkBidT bidEvent(cachedEvent.GetAuctionId() + auctionIdOffset_, cachedEvent.GetBidderId(),
                        cachedEvent.GetPrice(), currentTimeMs);
                new (writeBuffer++) enjima::core::Record<NEXMarkBidT>(currentTimeMs, bidEvent);
            }
        }

    private:
        const std::vector<NEXMarkBidT>* eventCachePtr_{nullptr};
        std::vector<NEXMarkBidT>::const_iterator cacheIterator_{};
        uint32_t numAuctionsInCache_{0};
        uint32_t auctionIdOffset_{0};
    };

    class NEXMarkCurrencyConvertFunction final : public api::MapFunction<NEXMarkBidT, NEXMarkQ1ConvertedBidT> {
    public:
        static constexpr double kUsdToEurConversionRate = 0.908;
        static constexpr double kCentsUsdToEurFactor = kUsdToEurConversionRate / 100.0;

        NEXMarkQ1ConvertedBidT operator()(const NEXMarkBidT& bid) override
        {
            const double convertedPrice = static_cast<double>(bid.GetPrice()) * kCentsUsdToEurFactor;
            return {bid.GetAuctionId(), bid.GetBidderId(), convertedPrice, bid.GetTimestamp()};
        }
    };

    class NEXMarkQ2ProjectFunction final : public api::MapFunction<NEXMarkBidT, NEXMarkQ2ProjectedBidT> {
    public:
        NEXMarkQ2ProjectedBidT operator()(const NEXMarkBidT& bid) override
        {
            return {bid.GetAuctionId(), bid.GetPrice(), bid.GetTimestamp()};
        }
    };

    template<typename TInput>
    class NEXMarkGenericNoOpSinkFunction final : public api::SinkFunction<TInput> {
    public:
        void Execute([[maybe_unused]] uint64_t timestamp, [[maybe_unused]] TInput inputEvent) override
        {
            assert(timestamp > 0);
        }
    };

    class NEXMarkQ5ProjectFunction final : public api::MapFunction<NEXMarkBidT, NEXMarkProjectedBidT> {
    public:
        NEXMarkProjectedBidT operator()(const NEXMarkBidT& bid) override
        {
            return {bid.GetAuctionId(), bid.GetTimestamp()};
        }
    };

    class NEXMarkQ5WinEmitIdentMapFunction final : public api::MapFunction<NEXMarkQ5WinEmitT, NEXMarkQ5WinEmitT> {
    public:
        NEXMarkQ5WinEmitT operator()(const NEXMarkQ5WinEmitT& inputEvent) override
        {
            return inputEvent;
        }
    };

    class NEXMarkQ5MaxCountAggFunction final
        : public api::KeyedAggregateFunction<NEXMarkQ5WinEmitT, NEXMarkQ5MaxCountEmitT> {
    public:
        void operator()(const NEXMarkQ5WinEmitT& winEvent) override
        {
            if (const auto cnt = winEvent.GetCount(); cnt > maxCount_) {
                maxCount_ = cnt;
            }
        }

        std::vector<NEXMarkQ5MaxCountEmitT>& GetResult() override
        {
            resultVec_.clear();
            if (maxCount_ > 0) {
                resultVec_.emplace_back(maxCount_, runtime::GetSystemTimeMillis());
                maxCount_ = 0;
            }
            return resultVec_;
        }

    private:
        uint64_t maxCount_{0};
        std::vector<NEXMarkQ5MaxCountEmitT> resultVec_{};
    };

    class NEXMarkQ5WinKeyExtractFunction final : public api::KeyExtractionFunction<NEXMarkQ5WinEmitT, uint64_t> {
    public:
        uint64_t operator()([[maybe_unused]] const NEXMarkQ5WinEmitT& event) override
        {
            return 0;
        }
    };

    class NEXMarkQ5MaxKeyExtractFunction final : public api::KeyExtractionFunction<NEXMarkQ5MaxCountEmitT, uint64_t> {
    public:
        uint64_t operator()([[maybe_unused]] const NEXMarkQ5MaxCountEmitT& event) override
        {
            return 0;
        }
    };

    class NEXMarkQ5EquiJoinFunction final
        : public api::JoinFunction<NEXMarkQ5WinEmitT, NEXMarkQ5MaxCountEmitT, NEXMarkQ5JoinEmitT> {
    public:
        NEXMarkQ5JoinEmitT operator()(const NEXMarkQ5WinEmitT& winEvent,
                const NEXMarkQ5MaxCountEmitT& maxEvent) override
        {
            return {winEvent.GetAuctionId(), winEvent.GetCount(), maxEvent.GetMaxCount(), winEvent.GetTimestamp()};
        }
    };

    class NEXMarkBidAuctionIdKeyExtractFunction final : public api::KeyExtractionFunction<NEXMarkBidT, uint32_t> {
    public:
        uint32_t operator()(const NEXMarkBidT& bidEvent) override
        {
            return bidEvent.GetAuctionId();
        }
    };

    class NEXMarkAuctionIdKeyExtractFunction final : public api::KeyExtractionFunction<NEXMarkAuctionT, uint32_t> {
    public:
        uint32_t operator()(const NEXMarkAuctionT& auctionEvent) override
        {
            return auctionEvent.GetAuctionId();
        }
    };

    class NEXMarkPersonIdKeyExtractFunction final : public api::KeyExtractionFunction<NEXMarkPersonT, uint32_t> {
    public:
        uint32_t operator()(const NEXMarkPersonT& personEvent) override
        {
            return personEvent.GetId();
        }
    };

    class NEXMarkAuctionSellerIdKeyExtractFunction final
        : public api::KeyExtractionFunction<NEXMarkAuctionT, uint32_t> {
    public:
        uint32_t operator()(const NEXMarkAuctionT& auctionEvent) override
        {
            return auctionEvent.GetSellerId();
        }
    };

    class NEXMarkQ8NSJoinFunction final : public api::JoinFunction<NEXMarkBidT, NEXMarkAuctionT, NEXMarkQ8NSJoinEmitT> {
    public:
        NEXMarkQ8NSJoinEmitT operator()(const NEXMarkBidT& bidEvent, const NEXMarkAuctionT& auctionEvent) override
        {
            return {bidEvent.GetAuctionId(), bidEvent.GetBidderId(), bidEvent.GetPrice(), bidEvent.GetTimestamp(),
                    auctionEvent.GetSellerId(), auctionEvent.GetInitialBid(), auctionEvent.GetReserve(),
                    auctionEvent.GetExpires(), auctionEvent.GetCategory(), auctionEvent.GetTimestamp(),
                    runtime::GetSystemTimeMillis()};
        }
    };

    class NEXMarkQ8AuctionPersonJoinFunction final
        : public api::JoinFunction<NEXMarkAuctionT, NEXMarkPersonT, NEXMarkQ8JoinEmitT> {
    public:
        NEXMarkQ8JoinEmitT operator()(const NEXMarkAuctionT& auctionEvent, const NEXMarkPersonT& personEvent) override
        {
            return NEXMarkQ8JoinEmitT{personEvent.GetId(), personEvent.GetName(), personEvent.GetTimestamp(),
                    auctionEvent.GetTimestamp()};
        }
    };
}// namespace enjima::workload::functions

// Original Q5 -> NEXMarkBidT emits top-1 hot auctionId by count of bids in a window.
template<>
class enjima::api::MergeableKeyedAggregateFunction<NEXMarkBidT, NEXMarkQ5WinEmitT>
    : public enjima::api::KeyedAggregateFunction<NEXMarkBidT, NEXMarkQ5WinEmitT> {
    using NEXMarkQ5MergeableFunction = enjima::api::MergeableKeyedAggregateFunction<NEXMarkBidT, NEXMarkQ5WinEmitT>;

public:
    MergeableKeyedAggregateFunction()
    {
        counts_.reserve(4096);
        results_.reserve(1);
    }

    void operator()(const NEXMarkBidT& inputEvent) override
    {
        ++counts_[inputEvent.GetAuctionId()];
    }

    void Merge(const std::vector<NEXMarkQ5MergeableFunction>& vecOfCompletedPanes)
    {
        counts_.clear();
        for (const auto& pane: vecOfCompletedPanes) {
            for (const auto& [auctionId, bidCount]: pane.counts_) {
                counts_[auctionId] += bidCount;
            }
        }
    }

    std::vector<NEXMarkQ5WinEmitT>& GetResult() override
    {
        results_.clear();
        uint64_t maxCount = 0;
        uint32_t hotAuctionId = 0;
        for (const auto& [auctionId, bidCount]: counts_) {
            if (bidCount > maxCount) {
                maxCount = bidCount;
                hotAuctionId = auctionId;
            }
        }
        if (maxCount > 0) {
            results_.emplace_back(hotAuctionId, maxCount, runtime::GetSystemTimeMillis());
        }
        return results_;
    }

    void Reset()
    {
        counts_.clear();
        results_.clear();
    }

    void InitializeActivePane([[maybe_unused]] NEXMarkQ5MergeableFunction& activePaneFunctor) {}

private:
    ankerl::unordered_dense::map<uint32_t, uint64_t> counts_{};
    std::vector<NEXMarkQ5WinEmitT> results_{};
};

// NebulaStream Q5 -> Emits all auction counts of bids in a window to feed downstream max-window & join.
template<>
class enjima::api::MergeableKeyedAggregateFunction<NEXMarkProjectedBidT, NEXMarkQ5WinEmitT>
    : public enjima::api::KeyedAggregateFunction<NEXMarkProjectedBidT, NEXMarkQ5WinEmitT> {
    using NEXMarkQ5NSMergeableFunction =
            enjima::api::MergeableKeyedAggregateFunction<NEXMarkProjectedBidT, NEXMarkQ5WinEmitT>;

public:
    MergeableKeyedAggregateFunction()
    {
        counts_.reserve(4096);
        results_.reserve(4096);
    }

    void operator()(const NEXMarkProjectedBidT& inputEvent) override
    {
        ++counts_[inputEvent.GetAuctionId()];
    }

    void Merge(const std::vector<NEXMarkQ5NSMergeableFunction>& vecOfCompletedPanes)
    {
        counts_.clear();
        for (const auto& pane: vecOfCompletedPanes) {
            for (const auto& [auctionId, bidCount]: pane.counts_) {
                counts_[auctionId] += bidCount;
            }
        }
    }

    std::vector<NEXMarkQ5WinEmitT>& GetResult() override
    {
        results_.clear();
        results_.reserve(counts_.size());
        const auto now = runtime::GetSystemTimeMillis();
        for (const auto& [auctionId, bidCount]: counts_) {
            results_.emplace_back(auctionId, bidCount, now);
        }
        return results_;
    }

    void Reset()
    {
        counts_.clear();
        results_.clear();
    }

    void InitializeActivePane([[maybe_unused]] NEXMarkQ5NSMergeableFunction& activePaneFunctor) {}

private:
    ankerl::unordered_dense::map<uint32_t, uint64_t> counts_{};
    std::vector<NEXMarkQ5WinEmitT> results_{};
};

#endif//ENJIMA_BENCHMARKS_NEXMARK_FUNCTIONS_H
