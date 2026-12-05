//
// Created by mjasoria on 2026-11-12.
//

#ifndef ENJIMA_BENCHMARKS_NEXMARK_GENERATOR_MODEL_H
#define ENJIMA_BENCHMARKS_NEXMARK_GENERATOR_MODEL_H

#include <cmath>
#include <cstdint>
#include <random>

namespace enjima::benchmarks::workload::functions {

    /** Configuration parameters controlling the synthetic generation of NEXMark events.
     *
     * In canonical NEXMark, all generators share a synchronized virtual timeline defined by a sequence of event
     * indices: eventId = 0, 1, 2 ...
     *
     * This struct governs:
     * 1. Interleaving ratios (how many bids vs auctions vs persons are generated).
     * 2. Active auction windowing (how long auctions stay "open" to receive bids).
     * 3. Power-law / how-item skew (needed for Query 5 and Query 8 join selectivity + supporting other queries in
     * future).
     */
    struct NEXMarkGeneratorConfig {
        // Base ID offsets: avoid collisions with 0 or sentinel values
        static constexpr uint64_t FIRST_AUCTION_ID = 1000L;
        static constexpr uint64_t FIRST_PERSON_ID = 1000L;
        static constexpr uint64_t FIRST_CATEGORY_ID = 10L;

        // NUmber of yet-to-be-created IDs allowed ahead of current clock (simulates out-of-order bids)
        static constexpr uint32_t AUCTION_ID_LEAD = 10;
        static constexpr uint32_t PERSON_ID_LEAD = 10;

        // Granularity divisor: 1 out of every 100 auctions/bidders is designated as "hot"
        static constexpr uint32_t HOT_AUCTION_RATIO = 100;
        static constexpr uint32_t HOT_BIDDER_RATIO = 100;
        static constexpr uint32_t HOT_SELLER_RATIO = 100;

        // Event mix per epoch: 1 Person (2%), 3 Auctions (6%), 46 Bids (92%) = 50 events per epoch
        uint32_t personProportion{1};
        uint32_t auctionProportion{3};
        uint32_t bidProportion{46};
        uint32_t totalProportion{personProportion + auctionProportion + bidProportion};

        // window of concurrently open auctions eligible to receive bids (keeps Q8 join matches in flight)
        uint32_t numInFlightAuctions{100};
        uint32_t numActivePeople{100};

        // Skew probability for hot auctions/bidders (power-law distribution)
        // P(bid targets hot auction) = 1 - 1/hotAuctionRatio (99% default; drives Q5 hot items)
        uint32_t hotAuctionRatio{100};
        uint32_t hotBiddersRatio{100};
        uint32_t hotSellersRatio{100};

        NEXMarkGeneratorConfig() = default;

        // Preset for workloads without actual person events (such as NebulaStream Q8: 10% auctions, 90% bids)
        static NEXMarkGeneratorConfig BidAndAuctionOnly(uint32_t auctionProp = 1, uint32_t bidProp = 9)
        {
            NEXMarkGeneratorConfig config;
            config.personProportion = 0;
            config.auctionProportion = auctionProp;
            config.bidProportion = bidProp;
            config.totalProportion = auctionProp + bidProp;
            return config;
        }

        // Preset for canonical Q8 (Person + Auction only: default 1 person : 3 auctions -> 25%/75% mix)
        static NEXMarkGeneratorConfig PersonAndAuctionOnly(uint32_t personProp = 1, uint32_t auctionProp = 3)
        {
            NEXMarkGeneratorConfig config;
            config.personProportion = personProp;
            config.auctionProportion = auctionProp;
            config.bidProportion = 0;
            config.totalProportion = personProp + auctionProp;
            return config;
        }
    };

    class NEXMarkGeneratorModel {
    public:
        static uint32_t LastBase0AuctionId(const NEXMarkGeneratorConfig& config, const uint64_t eventId)
        {
            uint64_t epoch = eventId / config.totalProportion;
            uint64_t offset = eventId % config.totalProportion;

            if (offset < config.personProportion) {
                epoch = (epoch > 0) ? epoch - 1 : 0;
                offset = config.auctionProportion - 1;
            }
            else if (offset >= (config.personProportion + config.auctionProportion)) {
                offset = config.auctionProportion - 1;
            }
            else {
                offset -= config.personProportion;
            }
            return static_cast<uint32_t>(epoch * config.auctionProportion + offset);
        }

        template<typename RNG>
        static uint32_t NextBase0AuctionId(const NEXMarkGeneratorConfig& config, const uint64_t eventId, RNG& rng)
        {
            const uint32_t lastAuction = LastBase0AuctionId(config, eventId);
            const uint32_t minAuction =
                    (lastAuction >= config.numInFlightAuctions) ? lastAuction - config.numInFlightAuctions : 0;
            const uint32_t maxAuction = lastAuction;
            const uint32_t range = (maxAuction >= minAuction)
                                           ? maxAuction - minAuction + 1 + NEXMarkGeneratorConfig::AUCTION_ID_LEAD
                                           : 1;
            std::uniform_int_distribution dist(minAuction, minAuction + range - 1);
            return dist(rng);
        }

        template<typename RNG>
        static uint32_t NextAuctionIdForBid(const NEXMarkGeneratorConfig& config, const uint64_t eventId, RNG& rng)
        {
            std::uniform_int_distribution<uint32_t> ratioDist(0, config.hotAuctionRatio - 1);
            uint64_t base0Auction;

            // P(hot auction) = 1 - 1/hotAuctionRatio
            if (config.hotAuctionRatio > 0 && ratioDist(rng) > 0) {
                base0Auction = (LastBase0AuctionId(config, eventId) / NEXMarkGeneratorConfig::HOT_AUCTION_RATIO) *
                               NEXMarkGeneratorConfig::HOT_AUCTION_RATIO;
            }
            else {
                base0Auction = NextBase0AuctionId(config, eventId, rng);
            }
            return base0Auction + NEXMarkGeneratorConfig::FIRST_AUCTION_ID;
        }

        static uint32_t LastBase0PersonId(const NEXMarkGeneratorConfig& config, const uint64_t eventId)
        {
            const uint64_t epoch = eventId / config.totalProportion;
            uint64_t offset = eventId % config.totalProportion;

            if (offset >= config.personProportion) {
                offset = (config.personProportion > 0) ? config.personProportion - 1 : 0;
            }
            return static_cast<uint32_t>(epoch * config.personProportion + offset);
        }

        template<typename RNG>
        static uint32_t NextBase0PersonId(const NEXMarkGeneratorConfig& config, uint64_t eventId, RNG& rng)
        {
            const uint32_t numPeople = LastBase0PersonId(config, eventId) + 1;
            const uint32_t activePeople = std::min(numPeople, config.numActivePeople);
            const uint32_t range = activePeople + NEXMarkGeneratorConfig::PERSON_ID_LEAD;

            std::uniform_int_distribution<uint32_t> dist(0, range > 0 ? range - 1 : 0);
            return (numPeople > activePeople ? numPeople - activePeople : 0) + dist(rng);
        }


        template<typename RNG>
        static uint64_t NextPrice(RNG& rng)
        {

            std::uniform_real_distribution dist(0.0, 1.0);
            return static_cast<uint64_t>(std::round(std::pow(10.0, dist(rng) * 6.0) * 100.0));
        }

        static bool IsBidEvent(const NEXMarkGeneratorConfig& config, const uint64_t eventId)
        {
            const uint64_t offset = eventId % config.totalProportion;
            return offset >= (config.personProportion + config.auctionProportion);
        }

        static bool IsAuctionEvent(const NEXMarkGeneratorConfig& config, const uint64_t eventId)
        {
            const uint64_t offset = eventId % config.totalProportion;
            return offset >= config.personProportion && offset < (config.personProportion + config.auctionProportion);
        }

        static bool IsPersonEvent(const NEXMarkGeneratorConfig& config, const uint64_t eventId)
        {
            const uint64_t offset = eventId % config.totalProportion;
            return offset < config.personProportion;
        }
    };
}// namespace enjima::benchmarks::workload::functions

#endif//ENJIMA_BENCHMARKS_NEXMARK_GENERATOR_MODEL_H