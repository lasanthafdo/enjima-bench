//
// Created by mjasoria on 2026-12-03.
//

#ifndef ENJIMA_BENCHMARKS_IN_MEMORY_FIXED_RATE_NEXMARK_AUCTION_SOURCE_OPERATOR_H
#define ENJIMA_BENCHMARKS_IN_MEMORY_FIXED_RATE_NEXMARK_AUCTION_SOURCE_OPERATOR_H

#include "enjima/api/data_types/NEXMarkAuctionEvent.h"
#include "enjima/benchmarks/workload/WorkloadException.h"
#include "enjima/benchmarks/workload/functions/NEXMarkFunctions.h"
#include "enjima/benchmarks/workload/operators/InMemoryFixedRateSourceOperator.h"
#include "enjima/benchmarks/workload/operators/NEXMarkGeneratorModel.h"

#include <random>
#include <vector>

namespace enjima::workload::operators {
    template<typename Duration>
    class InMemoryFixedRateNEXMarkAuctionSourceOperator
        : public InMemoryFixedRateSourceOperator<api::data_types::NEXMarkAuctionEvent, Duration,
                  functions::NEXMarkAuctionGenFunc> {
    public:
        using BaseT = InMemoryFixedRateSourceOperator<api::data_types::NEXMarkAuctionEvent, Duration,
                functions::NEXMarkAuctionGenFunc>;
        using BaseT::BaseT;

        void PopulateEventCache(uint32_t numAuctionsToGenerate,
                const benchmarks::workload::functions::NEXMarkGeneratorConfig& config =
                        benchmarks::workload::functions::NEXMarkGeneratorConfig::BidAndAuctionOnly(),
                std::vector<api::data_types::NEXMarkAuctionEvent>* externalCachePtr = nullptr)
        {
            using NEXMarkConfigT = benchmarks::workload::functions::NEXMarkGeneratorConfig;
            using NEXMarkModelT = benchmarks::workload::functions::NEXMarkGeneratorModel;

            if (config.auctionProportion == 0 || config.totalProportion == 0) {
                throw benchmarks::workload::WorkloadException{
                        "auctionProportion and totalProportion must be > 0 for NEXMarkAuctionSourceOperator!"};
            }
            if (numAuctionsToGenerate == 0) {
                throw benchmarks::workload::WorkloadException{
                        "numAuctionsToGenerate must be > 0 for NEXMarkAuctionSourceOperator!"};
            }

            auto* targetCache = (externalCachePtr != nullptr) ? externalCachePtr : &this->ownedEventCache_;
            if (externalCachePtr == nullptr || targetCache->empty()) {
                targetCache->clear();
                targetCache->reserve(numAuctionsToGenerate);

                constexpr uint64_t kAuctionLifetimeMs = 6000;
                uint64_t eventId = 0;
                while (targetCache->size() < numAuctionsToGenerate) {
                    if (NEXMarkModelT::IsAuctionEvent(config, eventId)) {
                        const uint32_t auctionId =
                                NEXMarkModelT::LastBase0AuctionId(config, eventId) + NEXMarkConfigT::FIRST_AUCTION_ID;
                        const uint32_t sellerId = NEXMarkModelT::NextBase0PersonId(config, eventId, mtRng_) +
                                                  NEXMarkConfigT::FIRST_PERSON_ID;
                        const uint32_t initialBid = initialBidDist_(mtRng_);
                        const uint32_t reserve = initialBid + reserveDist_(mtRng_);
                        const uint32_t category =
                                static_cast<uint32_t>(NEXMarkConfigT::FIRST_CATEGORY_ID + categoryDist_(mtRng_));

                        // Store relative 6000 ms lifetime in expires_; currentTimeMs is added at emission time
                        targetCache->emplace_back(auctionId, initialBid, reserve, sellerId, 0, kAuctionLifetimeMs,
                                category);
                    }
                    ++eventId;
                }
            }
            else if (targetCache->size() != numAuctionsToGenerate) {
                throw benchmarks::workload::WorkloadException{
                        "Shared NEXMarkAuctionEvent cache size does not match requested numAuctionsToGenerate!"};
            }

            const uint64_t lastAuctionSeq = static_cast<uint64_t>(numAuctionsToGenerate) - 1;
            const uint64_t lastEventId =
                    (lastAuctionSeq / config.auctionProportion) * config.totalProportion + config.personProportion +
                    (lastAuctionSeq % config.auctionProportion);
            const uint32_t numPeopleInCache =
                    (config.personProportion > 0) ? (NEXMarkModelT::LastBase0PersonId(config, lastEventId) + 1) : 0;
            this->eventGenFunc_.SetCacheMetadata(numPeopleInCache);
            this->eventCachePtr_ = targetCache;
        }

    private:
        std::mt19937_64 mtRng_{this->rd()};
        std::uniform_int_distribution<uint32_t> initialBidDist_{100, 10000};
        std::uniform_int_distribution<uint32_t> reserveDist_{100, 5000};
        std::uniform_int_distribution<uint32_t> categoryDist_{0, 20};
    };
}// namespace enjima::workload::operators

#endif//ENJIMA_BENCHMARKS_IN_MEMORY_FIXED_RATE_NEXMARK_AUCTION_SOURCE_OPERATOR_H
