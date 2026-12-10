//
// Created by m34ferna on 01/05/25.
//

#ifndef ENJIMA_BENCHMARKS_IN_MEMORY_FIXED_RATE_SOURCE_OPERATOR_H
#define ENJIMA_BENCHMARKS_IN_MEMORY_FIXED_RATE_SOURCE_OPERATOR_H

#include "enjima/operators/LatencyTrackingSourceOperator.h"
#include "enjima/runtime/ExecutionEngine.h"

#include <atomic>
#include <future>
#include <queue>
#include <random>
#include <string>
#include <thread>
#include <vector>

namespace enjima::workload::functions {
    template<typename TFunc, typename TOutput>
    concept EventGenFuncT = requires(TFunc func, const std::vector<TOutput>* eventCachePtr, size_t numRecordsToWrite,
            uint64_t currentTimeMs, core::Record<TOutput>* writeBuffer, size_t numLatencyRecordsWritten) {
        func.Init(eventCachePtr);
        func(numRecordsToWrite, currentTimeMs, writeBuffer, numLatencyRecordsWritten);
    };
}// namespace enjima::workload::functions

namespace enjima::workload::operators {
    template<typename TOutput, typename Duration, functions::EventGenFuncT<TOutput> TGenFunc>
    class InMemoryFixedRateSourceOperator
        : public enjima::operators::LatencyTrackingSourceOperator<TOutput, Duration> {
    public:
        using RecordT = core::Record<TOutput>;

        InMemoryFixedRateSourceOperator(enjima::operators::OperatorID opId, const std::string& opName,
                uint64_t latencyRecordEmitPeriodMs, uint64_t maxInputRate, uint64_t srcReservoirCapacity,
                uint64_t minInputRate = 0, const std::string& stepSizeStr = "0", uint64_t shiftInterval = 0,
                bool useProcessingLatency = false);

        ~InMemoryFixedRateSourceOperator() override;

        void CancelEventGeneration();
        void GenerateEvents();
        void Initialize(runtime::ExecutionEngine* executionEngine, memory::MemoryManager* memoryManager,
                metrics::Profiler* profiler) override;

    protected:
        bool EmitEvent(core::OutputCollector* collector) override;
        uint32_t EmitBatch(uint32_t maxRecordsToWrite, [[maybe_unused]] void* outputBuffer,
                core::OutputCollector* collector) override;
        TOutput GenerateQueueEvent() override;
        bool GenerateQueueRecord(RecordT& outputRecord) override;

        void SleepIfNeeded();
        void SetWorkloadType();
        void UpdateInputRateIfNeeded(uint64_t currentTimeMillis);
        void FlipCoinAndChangeInputRate();

        const char delim_ = '_';

        std::random_device rd;
        std::mt19937 mtEng{rd()};

        std::vector<TOutput> ownedEventCache_;
        std::vector<TOutput>* eventCachePtr_{&ownedEventCache_};
        std::vector<TOutput>* postDriftEventCachePtr_{nullptr};
        bool destructExternalCache_{false};
        TGenFunc eventGenFunc_{};

        uint64_t currentMaxEmitRatePerMs_;
        const uint64_t minEmitRatePerMs_;
        const uint64_t maxEmitRatePerMs_;
        const uint64_t shiftIntervalMs_;
        uint64_t stepSize_{0};
        std::queue<int64_t> stepSizeQ_;
        uint64_t lastInputRateChangeAtMs_{0};
        uint64_t currentEmittedInMs_{0};
        uint64_t nextEmitStartUs_{0};
        uint8_t workloadType_{InMemoryFixedRateSourceOperator::kConstantRate_};
        const bool useProcessingLatency_{false};

        // Generator member variables (keep eventGenThread_ last)
        std::promise<void> readyPromise_;
        std::atomic<bool> genTaskRunning_{true};
        std::atomic<size_t> cachedReadIdx_{0};
        std::atomic<size_t> cachedWriteIdx_{0};
        uint64_t srcReservoirCapacity_;
        RecordT* eventReservoir_;
        void* genWriteBufferBeginPtr_{nullptr};
        std::thread eventGenThread_{&InMemoryFixedRateSourceOperator::GenerateEvents, this};
    };
}// namespace enjima::workload::operators

#include "InMemoryFixedRateSourceOperator.tpp"

#endif//ENJIMA_BENCHMARKS_IN_MEMORY_FIXED_RATE_SOURCE_OPERATOR_H
