//
// Created by mjasoria on 2026-12-03.
//

#ifndef ENJIMA_BENCHMARKS_IN_MEMORY_FIXED_RATE_NEXMARK_BID_SOURCE_OPERATOR_H
#define ENJIMA_BENCHMARKS_IN_MEMORY_FIXED_RATE_NEXMARK_BID_SOURCE_OPERATOR_H

#include "enjima/api/data_types/NEXMarkBidEvent.h"
#include "enjima/benchmarks/workload/WorkloadException.h"
#include "enjima/benchmarks/workload/functions/NEXMarkFunctions.h"
#include "enjima/benchmarks/workload/operators/InMemoryFixedRateSourceOperator.h"
#include "enjima/benchmarks/workload/operators/NEXMarkGeneratorModel.h"

#include <random>
#include <vector>

namespace enjima::workload::operators {
    template<typename Duration>
    class InMemoryFixedRateNEXMarkBidSourceOperator
        : public InMemoryFixedRateSourceOperator<api::data_types::NEXMarkBidEvent, Duration,
                  functions::NEXMarkBidGenFunc> {
    public:
        using BaseT = InMemoryFixedRateSourceOperator<api::data_types::NEXMarkBidEvent, Duration,
                functions::NEXMarkBidGenFunc>;
        using BaseT::BaseT;

        void PopulateEventCache(uint32_t numBidsToGenerate,
                const benchmarks::workload::functions::NEXMarkGeneratorConfig& config = {},
                std::vector<api::data_types::NEXMarkBidEvent>* externalCachePtr = nullptr)
        {
            using NEXMarkModelT = benchmarks::workload::functions::NEXMarkGeneratorModel;

            if (config.bidProportion == 0 || config.totalProportion == 0) {
                throw benchmarks::workload::WorkloadException{
                        "bidProportion and totalProportion must be > 0 for NEXMarkBidSourceOperator!"};
            }
            if (numBidsToGenerate == 0) {
                throw benchmarks::workload::WorkloadException{
                        "numBidsToGenerate must be > 0 for NEXMarkBidSourceOperator!"};
            }

            auto* targetCache = (externalCachePtr != nullptr) ? externalCachePtr : &this->ownedEventCache_;
            if (externalCachePtr == nullptr || targetCache->empty()) {
                targetCache->clear();
                targetCache->reserve(numBidsToGenerate);

                uint64_t eventId = 0;
                while (targetCache->size() < numBidsToGenerate) {
                    if (NEXMarkModelT::IsBidEvent(config, eventId)) {
                        const uint32_t auctionId = NEXMarkModelT::NextAuctionIdForBid(config, eventId, mtRng_);
                        const uint32_t bidderId = bidderDist_(mtRng_);
                        const uint64_t price = NEXMarkModelT::NextPrice(mtRng_);
                        targetCache->emplace_back(auctionId, bidderId, price, 0);
                    }
                    ++eventId;
                }
            }
            else if (targetCache->size() != numBidsToGenerate) {
                throw benchmarks::workload::WorkloadException{
                        "Shared NEXMarkBidEvent cache size does not match requested numBidsToGenerate!"};
            }

            const uint64_t lastBidSeq = static_cast<uint64_t>(numBidsToGenerate) - 1;
            const uint64_t lastEventId =
                    (lastBidSeq / config.bidProportion) * config.totalProportion + config.personProportion +
                    config.auctionProportion + (lastBidSeq % config.bidProportion);
            const uint32_t numAuctionsInCache =
                    (config.auctionProportion > 0) ? (NEXMarkModelT::LastBase0AuctionId(config, lastEventId) + 1) : 0;
            this->eventGenFunc_.SetCacheMetadata(numAuctionsInCache);
            this->eventCachePtr_ = targetCache;
        }

    private:
        std::mt19937_64 mtRng_{this->rd()};
        std::uniform_int_distribution<uint32_t> bidderDist_{1, 10000};
    };
}// namespace enjima::workload::operators

#endif//ENJIMA_BENCHMARKS_IN_MEMORY_FIXED_RATE_NEXMARK_BID_SOURCE_OPERATOR_H
