//
// Created by mjasoria on 2026-12-03.
//

#ifndef ENJIMA_BENCHMARKS_IN_MEMORY_FIXED_RATE_NEXMARK_PERSON_SOURCE_OPERATOR_H
#define ENJIMA_BENCHMARKS_IN_MEMORY_FIXED_RATE_NEXMARK_PERSON_SOURCE_OPERATOR_H

#include "enjima/api/data_types/NEXMarkPersonEvent.h"
#include "enjima/benchmarks/workload/WorkloadException.h"
#include "enjima/benchmarks/workload/functions/NEXMarkFunctions.h"
#include "enjima/benchmarks/workload/operators/InMemoryFixedRateSourceOperator.h"
#include "enjima/benchmarks/workload/operators/NEXMarkGeneratorModel.h"

#include <vector>

namespace enjima::workload::operators {
    template<typename Duration>
    class InMemoryFixedRateNEXMarkPersonSourceOperator
        : public InMemoryFixedRateSourceOperator<api::data_types::NEXMarkPersonEvent, Duration,
                  functions::NEXMarkPersonGenFunc> {
    public:
        using BaseT = InMemoryFixedRateSourceOperator<api::data_types::NEXMarkPersonEvent, Duration,
                functions::NEXMarkPersonGenFunc>;
        using BaseT::BaseT;

        void PopulateEventCache(const uint32_t numPersonsToGenerate,
                const benchmarks::workload::functions::NEXMarkGeneratorConfig& config =
                        benchmarks::workload::functions::NEXMarkGeneratorConfig::PersonAndAuctionOnly(),
                std::vector<api::data_types::NEXMarkPersonEvent>* externalCachePtr = nullptr)
        {
            using NEXMarkConfigT = benchmarks::workload::functions::NEXMarkGeneratorConfig;
            using NEXMarkModelT = benchmarks::workload::functions::NEXMarkGeneratorModel;

            if (config.personProportion == 0 || config.totalProportion == 0) {
                throw benchmarks::workload::WorkloadException{
                        "personProportion and totalProportion must be > 0 for NEXMarkPersonSourceOperator!"};
            }
            if (numPersonsToGenerate == 0) {
                throw benchmarks::workload::WorkloadException{
                        "numPersonsToGenerate must be > 0 for NEXMarkPersonSourceOperator!"};
            }

            auto* targetCache = (externalCachePtr != nullptr) ? externalCachePtr : &this->ownedEventCache_;
            if (externalCachePtr == nullptr || targetCache->empty()) {
                targetCache->clear();
                targetCache->reserve(numPersonsToGenerate);

                uint64_t eventId = 0;
                while (targetCache->size() < numPersonsToGenerate) {
                    if (NEXMarkModelT::IsPersonEvent(config, eventId)) {
                        const uint32_t personId =
                                NEXMarkModelT::LastBase0PersonId(config, eventId) + NEXMarkConfigT::FIRST_PERSON_ID;
                        api::data_types::NEXMarkPersonEvent personEvent;
                        personEvent.SetIdAndName(personId);
                        targetCache->emplace_back(personEvent);
                    }
                    ++eventId;
                }
            }
            else if (targetCache->size() != numPersonsToGenerate) {
                throw benchmarks::workload::WorkloadException{
                        "Shared NEXMarkPersonEvent cache size does not match requested numPersonsToGenerate!"};
            }
            this->eventCachePtr_ = targetCache;
        }
    };
}// namespace enjima::workload::operators

#endif//ENJIMA_BENCHMARKS_IN_MEMORY_FIXED_RATE_NEXMARK_PERSON_SOURCE_OPERATOR_H
