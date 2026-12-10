//
// Created by m34ferna on 01/05/25.
//

#ifndef ENJIMA_BENCHMARKS_IN_MEMORY_FIXED_RATE_SOURCE_OPERATOR_TPP
#define ENJIMA_BENCHMARKS_IN_MEMORY_FIXED_RATE_SOURCE_OPERATOR_TPP

#include "enjima/benchmarks/workload/WorkloadException.h"
#include "enjima/runtime/RuntimeTypes.h"
#include "spdlog/spdlog.h"

#include <cassert>
#include <chrono>
#include <cstring>

namespace enjima::workload::operators {
    template<typename TOutput, typename Duration, functions::EventGenFuncT<TOutput> TGenFunc>
    InMemoryFixedRateSourceOperator<TOutput, Duration, TGenFunc>::InMemoryFixedRateSourceOperator(
            enjima::operators::OperatorID opId, const std::string& opName, uint64_t latencyRecordEmitPeriodMs,
            uint64_t maxInputRate, uint64_t srcReservoirCapacity, uint64_t minInputRate,
            const std::string& stepSizeStr, uint64_t shiftInterval, bool useProcessingLatency)
        : enjima::operators::LatencyTrackingSourceOperator<TOutput, Duration>(opId, opName, latencyRecordEmitPeriodMs),
          currentMaxEmitRatePerMs_(maxInputRate / 1000), minEmitRatePerMs_(minInputRate / 1000),
          maxEmitRatePerMs_(maxInputRate / 1000), shiftIntervalMs_(shiftInterval),
          useProcessingLatency_(useProcessingLatency), srcReservoirCapacity_(srcReservoirCapacity),
          eventReservoir_(
                  static_cast<RecordT*>(aligned_alloc(ENJIMA_BUFFER_ALIGNMENT, sizeof(RecordT) * srcReservoirCapacity)))
    {
        if (size_t tokEnd = stepSizeStr.find(delim_); tokEnd != std::string::npos) {
            size_t tokStart = 0;
            stepSize_ = 0;
            while (tokEnd != std::string::npos) {
                const auto currentStepSize = std::stol(stepSizeStr.substr(tokStart, tokEnd - tokStart));
                stepSizeQ_.push(currentStepSize / 1000);
                tokStart = tokEnd + 1;
                tokEnd = stepSizeStr.find(delim_, tokStart);
            }
            auto lastStepSize = std::stol(stepSizeStr.substr(tokStart));
            stepSizeQ_.push(lastStepSize / 1000);
        }
        else {
            stepSize_ = std::stoul(stepSizeStr) / 1000;
        }
        nextEmitStartUs_ = runtime::GetSteadyClockMicros() + 1000;
    }

    template<typename TOutput, typename Duration, functions::EventGenFuncT<TOutput> TGenFunc>
    InMemoryFixedRateSourceOperator<TOutput, Duration, TGenFunc>::~InMemoryFixedRateSourceOperator()
    {
        genTaskRunning_.store(false, std::memory_order::release);
        if (eventGenThread_.joinable()) {
            eventGenThread_.join();
        }
        free(static_cast<void*>(eventReservoir_));
        if (destructExternalCache_) {
            if (eventCachePtr_ != &ownedEventCache_) {
                delete eventCachePtr_;
            }
            delete postDriftEventCachePtr_;
        }
    }

    template<typename TOutput, typename Duration, functions::EventGenFuncT<TOutput> TGenFunc>
    void InMemoryFixedRateSourceOperator<TOutput, Duration, TGenFunc>::CancelEventGeneration()
    {
        genTaskRunning_.store(false, std::memory_order::release);
        if (eventGenThread_.joinable()) {
            eventGenThread_.join();
        }
    }

    template<typename TOutput, typename Duration, functions::EventGenFuncT<TOutput> TGenFunc>
    bool InMemoryFixedRateSourceOperator<TOutput, Duration, TGenFunc>::EmitEvent(core::OutputCollector* collector)
    {
        if (useProcessingLatency_) {
            const auto currentTime = runtime::GetSystemTimeMillis();
            if (currentTime >= (this->latencyRecordLastEmittedAt_ + this->latencyRecordEmitPeriodMs_)) {
#if ENJIMA_METRICS_LEVEL >= 3
                auto metricsVec = new std::vector<uint64_t>;
                metricsVec->emplace_back(runtime::GetSystemTimeMicros());
                collector->Collect(
                        RecordT(RecordT::RecordType::kLatency, runtime::GetSystemTime<Duration>(), metricsVec));
#else
                collector->Collect(RecordT(RecordT::RecordType::kLatency, runtime::GetSystemTime<Duration>()));
#endif
                this->latencyRecordLastEmittedAt_ = currentTime;
                return true;
            }
        }
        if (cachedWriteIdx_.load(std::memory_order::acquire) > cachedReadIdx_.load(std::memory_order::acquire)) {
            auto readBeginIdx = cachedReadIdx_.load(std::memory_order::acquire) % srcReservoirCapacity_;
            auto nextRecord = eventReservoir_[readBeginIdx];
            cachedReadIdx_.fetch_add(1, std::memory_order::acq_rel);
            collector->Collect(nextRecord);
            return true;
        }
        return false;
    }

    template<typename TOutput, typename Duration, functions::EventGenFuncT<TOutput> TGenFunc>
    uint32_t InMemoryFixedRateSourceOperator<TOutput, Duration, TGenFunc>::EmitBatch(const uint32_t maxRecordsToWrite,
            [[maybe_unused]] void* outputBuffer, core::OutputCollector* collector)
    {
        uint32_t numLatencyRecordsOut = 0;
        if (useProcessingLatency_ && maxRecordsToWrite > 0) {
            const auto currentTime = runtime::GetSystemTimeMillis();
            if (currentTime >= (this->latencyRecordLastEmittedAt_ + this->latencyRecordEmitPeriodMs_)) {
#if ENJIMA_METRICS_LEVEL >= 3
                auto metricsVec = new std::vector<uint64_t>;
                metricsVec->emplace_back(runtime::GetSystemTimeMicros());
                collector->Collect(
                        RecordT(RecordT::RecordType::kLatency, runtime::GetSystemTime<Duration>(), metricsVec));
#else
                collector->Collect(RecordT(RecordT::RecordType::kLatency, runtime::GetSystemTime<Duration>()));
#endif
                this->latencyRecordLastEmittedAt_ = currentTime;
                numLatencyRecordsOut = 1;
            }
        }
        const auto numRecordsToCopy =
                std::min(maxRecordsToWrite - numLatencyRecordsOut,
                        static_cast<uint32_t>(cachedWriteIdx_.load(std::memory_order::acquire) -
                                              cachedReadIdx_.load(std::memory_order::acquire)));
        if (numRecordsToCopy > 0) {
            const auto currentCachedReadIdx = cachedReadIdx_.load(std::memory_order::acquire);
            auto readBeginIdx = currentCachedReadIdx % srcReservoirCapacity_;
            const auto readEndIdx = readBeginIdx + numRecordsToCopy;
            auto srcBeginPtr = static_cast<void*>(&eventReservoir_[readBeginIdx]);
            if (readEndIdx > srcReservoirCapacity_) {
                const auto numRecordsToReadFromBeginning = readEndIdx - srcReservoirCapacity_;
                const auto numRecordsToReadFromEnd = numRecordsToCopy - numRecordsToReadFromBeginning;
                collector->CollectBatch<TOutput>(srcBeginPtr, numRecordsToReadFromEnd);
                // Circle back to read the rest of the events
                srcBeginPtr = static_cast<void*>(eventReservoir_);
                collector->CollectBatch<TOutput>(srcBeginPtr, numRecordsToReadFromBeginning);
            }
            else {
                collector->CollectBatch<TOutput>(srcBeginPtr, numRecordsToCopy);
            }
            cachedReadIdx_.store(currentCachedReadIdx + numRecordsToCopy, std::memory_order::release);
        }
        return numRecordsToCopy + numLatencyRecordsOut;
    }

    template<typename TOutput, typename Duration, functions::EventGenFuncT<TOutput> TGenFunc>
    TOutput InMemoryFixedRateSourceOperator<TOutput, Duration, TGenFunc>::GenerateQueueEvent()
    {
        throw benchmarks::workload::WorkloadException{"Unsupported method called!"};
    }

    template<typename TOutput, typename Duration, functions::EventGenFuncT<TOutput> TGenFunc>
    bool InMemoryFixedRateSourceOperator<TOutput, Duration, TGenFunc>::GenerateQueueRecord(RecordT& outputRecord)
    {
        if (useProcessingLatency_) {
            const auto currentTime = runtime::GetSystemTimeMillis();
            if (currentTime >= (this->latencyRecordLastEmittedAt_ + this->latencyRecordEmitPeriodMs_)) {
#if ENJIMA_METRICS_LEVEL >= 3
                auto metricsVec = new std::vector<uint64_t>;
                metricsVec->emplace_back(runtime::GetSystemTimeMicros());
                outputRecord = RecordT(RecordT::RecordType::kLatency, runtime::GetSystemTime<Duration>(), metricsVec);
#else
                outputRecord = RecordT(RecordT::RecordType::kLatency, runtime::GetSystemTime<Duration>());
#endif
                this->latencyRecordLastEmittedAt_ = currentTime;
                return true;
            }
        }
        if (cachedWriteIdx_.load(std::memory_order::acquire) > cachedReadIdx_.load(std::memory_order::acquire)) {
            auto readBeginIdx = cachedReadIdx_.load(std::memory_order::acquire) % srcReservoirCapacity_;
            outputRecord = eventReservoir_[readBeginIdx];
            cachedReadIdx_.fetch_add(1, std::memory_order::acq_rel);
            return true;
        }
        return false;
    }

    template<typename TOutput, typename Duration, functions::EventGenFuncT<TOutput> TGenFunc>
    void InMemoryFixedRateSourceOperator<TOutput, Duration, TGenFunc>::GenerateEvents()
    {
        try {
            readyPromise_.get_future().wait();
            // Environment initialization
            this->pExecutionEngine_->PinThreadToCpuListFromConfig(runtime::SupportedThreadType::kEventGen);
            pthread_setname_np(pthread_self(),
                    std::string("event_gen_").append(std::to_string(this->GetOperatorId())).c_str());
            SetWorkloadType();
            lastInputRateChangeAtMs_ = runtime::GetSystemTimeMillis();
            // End of environment initialization

            if (eventCachePtr_ == nullptr || eventCachePtr_->empty()) {
                throw benchmarks::workload::WorkloadException{
                        "Event cache is empty! Populate event cache before starting execution."};
            }
            auto blockSize = this->pMemoryManager_->GetDefaultNumEventsPerBlock();
            auto recordSize = sizeof(RecordT);
            genWriteBufferBeginPtr_ = aligned_alloc(ENJIMA_BUFFER_ALIGNMENT, blockSize * recordSize);
            while (genTaskRunning_.load(std::memory_order::acquire)) {
                SleepIfNeeded();
                auto currentTimeMillis = runtime::GetSystemTimeMillis();
                auto leftToEmitInMs = currentMaxEmitRatePerMs_ > currentEmittedInMs_
                                              ? currentMaxEmitRatePerMs_ - currentEmittedInMs_
                                              : 0;
                if (!useProcessingLatency_ && leftToEmitInMs > 0 && !this->emitLatencyMarker_ &&
                        currentTimeMillis >= this->latencyRecordLastEmittedAt_ + this->latencyRecordEmitPeriodMs_) {
                    this->latencyMarkerTime_ = runtime::GetSystemTime<Duration>();
                    this->emitLatencyMarker_ = true;
                }
                auto eventReservoirSize =
                        srcReservoirCapacity_ - (cachedWriteIdx_.load(std::memory_order::acquire) -
                                                        cachedReadIdx_.load(std::memory_order::acquire));
                const size_t numRecordsToWrite = std::min(leftToEmitInMs, std::min(eventReservoirSize, blockSize));
                if (numRecordsToWrite > 0) {
                    auto* writeBuffer = static_cast<RecordT*>(genWriteBufferBeginPtr_);
                    size_t numLatencyRecordsWritten = 0;
                    if (this->emitLatencyMarker_) {
#if ENJIMA_METRICS_LEVEL >= 3
                        auto metricsVec = new std::vector<uint64_t>;
                        metricsVec->emplace_back(runtime::GetSystemTimeMicros());
                        new (writeBuffer++)
                                RecordT(RecordT::RecordType::kLatency, this->latencyMarkerTime_, metricsVec);
#else
                        new (writeBuffer++) RecordT(RecordT::RecordType::kLatency, this->latencyMarkerTime_);
#endif
                        this->latencyRecordLastEmittedAt_ = currentTimeMillis;
                        this->emitLatencyMarker_ = false;
                        numLatencyRecordsWritten = 1;
                    }
                    eventGenFunc_(numRecordsToWrite, currentTimeMillis, writeBuffer, numLatencyRecordsWritten);

                    const auto currentCachedWriteIdx = cachedWriteIdx_.load(std::memory_order::acquire);
                    auto writeBeginIndex = currentCachedWriteIdx % srcReservoirCapacity_;
                    const auto writeEndIdx = writeBeginIndex + numRecordsToWrite;
                    auto* destBeginPtr = static_cast<void*>(&eventReservoir_[writeBeginIndex]);
                    if (writeEndIdx > srcReservoirCapacity_) {
                        const auto numRecordsToWriteAtBeginning = writeEndIdx - srcReservoirCapacity_;
                        auto numRecordsToWriteAtEnd = numRecordsToWrite - numRecordsToWriteAtBeginning;
                        std::memcpy(destBeginPtr, genWriteBufferBeginPtr_, numRecordsToWriteAtEnd * recordSize);
                        // Circle back to write the rest of the events
                        const auto currentGenWriteBufferPtr = static_cast<void*>(
                                static_cast<RecordT*>(genWriteBufferBeginPtr_) + numRecordsToWriteAtEnd);
                        destBeginPtr = static_cast<void*>(eventReservoir_);
                        std::memcpy(destBeginPtr, currentGenWriteBufferPtr, numRecordsToWriteAtBeginning * recordSize);
                    }
                    else {
                        std::memcpy(destBeginPtr, genWriteBufferBeginPtr_, numRecordsToWrite * recordSize);
                    }
                    currentEmittedInMs_ += numRecordsToWrite;
                    cachedWriteIdx_.store(currentCachedWriteIdx + numRecordsToWrite, std::memory_order::release);
                }
                if (workloadType_ != InMemoryFixedRateSourceOperator::kConstantRate_) {
                    UpdateInputRateIfNeeded(currentTimeMillis);
                }
            }
            free(genWriteBufferBeginPtr_);
        }
        catch (const std::exception& e) {
            spdlog::error("Exception raised by generator thread with operator ID {} : {}", this->GetOperatorId(),
                    e.what());
        }
    }

    template<typename TOutput, typename Duration, functions::EventGenFuncT<TOutput> TGenFunc>
    void InMemoryFixedRateSourceOperator<TOutput, Duration, TGenFunc>::Initialize(
            runtime::ExecutionEngine* executionEngine, memory::MemoryManager* memoryManager,
            metrics::Profiler* profiler)
    {
        enjima::operators::SourceOperator<TOutput>::Initialize(executionEngine, memoryManager, profiler);
        assert(eventCachePtr_ != nullptr);
        eventGenFunc_.Init(eventCachePtr_);
        readyPromise_.set_value();
    }

    template<typename TOutput, typename Duration, functions::EventGenFuncT<TOutput> TGenFunc>
    void InMemoryFixedRateSourceOperator<TOutput, Duration, TGenFunc>::SleepIfNeeded()
    {
        uint64_t currentTimeUs = runtime::GetSteadyClockMicros();
        if (currentEmittedInMs_ >= currentMaxEmitRatePerMs_) {
            if (nextEmitStartUs_ > currentTimeUs) {
                std::this_thread::sleep_until(
                        runtime::GetSteadyClockTimePoint<std::chrono::microseconds>(nextEmitStartUs_));
                currentTimeUs = runtime::GetSteadyClockMicros();
            }
        }
        while (currentTimeUs >= nextEmitStartUs_) {
            nextEmitStartUs_ += 1000;
            currentEmittedInMs_ = 0;
        }
    }

    template<typename TOutput, typename Duration, functions::EventGenFuncT<TOutput> TGenFunc>
    void InMemoryFixedRateSourceOperator<TOutput, Duration, TGenFunc>::SetWorkloadType()
    {
        if (minEmitRatePerMs_ > 0 && minEmitRatePerMs_ < maxEmitRatePerMs_ && shiftIntervalMs_ > 0) {
            if (stepSize_ > 0) {
                workloadType_ = InMemoryFixedRateSourceOperator::kStepIncrease_;
                currentMaxEmitRatePerMs_ = minEmitRatePerMs_;
                spdlog::info("Generating events with a step increase of {} e/ms every {} ms starting from {} e/ms "
                             "upto {} e/ms",
                        stepSize_, shiftIntervalMs_, minEmitRatePerMs_, maxEmitRatePerMs_);
            }
            else if (!stepSizeQ_.empty()) {
                workloadType_ = InMemoryFixedRateSourceOperator::kUserDefinedRateChange_;
                currentMaxEmitRatePerMs_ = minEmitRatePerMs_;
                spdlog::info("Generating events with a user-defined rate change every {} ms starting from {} e/ms "
                             "upto {} e/ms",
                        shiftIntervalMs_, minEmitRatePerMs_, maxEmitRatePerMs_);
            }
            else {
                workloadType_ = InMemoryFixedRateSourceOperator::kUnpredictableRateVariationsInRange_;
                spdlog::info("Generating events with random rate variations every {} ms upto a rate of {} e/ms",
                        shiftIntervalMs_, maxEmitRatePerMs_);
            }
            return;
        }
        if (shiftIntervalMs_ > 0 && postDriftEventCachePtr_ != nullptr) {
            workloadType_ = InMemoryFixedRateSourceOperator::kConceptDrift_;
            spdlog::info("Generating events with constant rate of {} e/ms and a concept drift at {} ms",
                    maxEmitRatePerMs_, shiftIntervalMs_);
            return;
        }
        spdlog::info("Generating events with a constant rate of {} e/ms", maxEmitRatePerMs_);
    }

    template<typename TOutput, typename Duration, functions::EventGenFuncT<TOutput> TGenFunc>
    void InMemoryFixedRateSourceOperator<TOutput, Duration, TGenFunc>::UpdateInputRateIfNeeded(
            const uint64_t currentTimeMillis)
    {
        if (currentTimeMillis > lastInputRateChangeAtMs_ + shiftIntervalMs_) {
            if (workloadType_ == InMemoryFixedRateSourceOperator::kStepIncrease_) {
                if (currentMaxEmitRatePerMs_ < maxEmitRatePerMs_) {
                    currentMaxEmitRatePerMs_ = std::min(currentMaxEmitRatePerMs_ + stepSize_, maxEmitRatePerMs_);
                    spdlog::debug("Setting input rate to {} e/ms", currentMaxEmitRatePerMs_);
                }
            }
            else if (workloadType_ == InMemoryFixedRateSourceOperator::kUserDefinedRateChange_) {
                if (!stepSizeQ_.empty()) {
                    const auto nextChangeInRate = stepSizeQ_.front();
                    stepSizeQ_.pop();
                    currentMaxEmitRatePerMs_ = std::min(currentMaxEmitRatePerMs_ + nextChangeInRate, maxEmitRatePerMs_);
                    spdlog::debug("Setting input rate to {} e/ms", currentMaxEmitRatePerMs_);
                }
            }
            else if (workloadType_ == InMemoryFixedRateSourceOperator::kConceptDrift_) {
                if (postDriftEventCachePtr_ != nullptr) {
                    eventCachePtr_->swap(*postDriftEventCachePtr_);
                    eventGenFunc_.Init(eventCachePtr_);
                    spdlog::debug("Changed event cache to the post-drift cache (or vice-versa)");
                }
            }
            else {
                assert(workloadType_ == InMemoryFixedRateSourceOperator::kUnpredictableRateVariationsInRange_);
                FlipCoinAndChangeInputRate();
                spdlog::debug("Setting input rate to {} e/ms", currentMaxEmitRatePerMs_);
            }
            lastInputRateChangeAtMs_ = currentTimeMillis;
        }
    }

    template<typename TOutput, typename Duration, functions::EventGenFuncT<TOutput> TGenFunc>
    void InMemoryFixedRateSourceOperator<TOutput, Duration, TGenFunc>::FlipCoinAndChangeInputRate()
    {
        static std::uniform_int_distribution boolDistrib(0, 1);
        std::uniform_int_distribution rateDistrib(minEmitRatePerMs_, maxEmitRatePerMs_ - 1);
        if (boolDistrib(mtEng) == 1) {
            currentMaxEmitRatePerMs_ = rateDistrib(mtEng);
        }
    }
}// namespace enjima::workload::operators

#endif//ENJIMA_BENCHMARKS_IN_MEMORY_FIXED_RATE_SOURCE_OPERATOR_TPP
