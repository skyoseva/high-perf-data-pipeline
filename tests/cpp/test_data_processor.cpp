#include <gtest/gtest.h>
#include <cmath>
#include <stdexcept>
#include <vector>
#include "DataProcessor.hpp"

TEST(WindowStreamProcessorTest, WarmupAndEviction) {
    WindowStreamProcessor proc(4, 2.5, 0.0, 100);

    // Warm-up phase: count < window_size_
    for (int i = 0; i < 3; ++i) {
        double val = 100.0 + i * 2.0;
        AnalysisResult res = proc.process_point(1761058800ULL + i, val);
        EXPECT_NEAR(res.moving_average, val, 1e-9);
        EXPECT_FALSE(res.is_anomaly);
    }

    // Window full: [100, 102, 104, 106] -> mean = 103.0
    AnalysisResult res4 = proc.process_point(1761058803ULL, 106.0);
    EXPECT_NEAR(res4.moving_average, 103.0, 1e-9);
    EXPECT_FALSE(res4.is_anomaly);

    // Evicts 100.0 -> [102, 104, 106, 108] -> mean = 105.0
    AnalysisResult res5 = proc.process_point(1761058804ULL, 108.0);
    EXPECT_NEAR(res5.moving_average, 105.0, 1e-9);
    EXPECT_FALSE(res5.is_anomaly);
}

TEST(WindowStreamProcessorTest, PercentageFloorAndAnomalyDetection) {
    WindowStreamProcessor proc(10, 2.0, 0.01, 50);

    AnalysisResult last{};
    for (int i = 0; i < 10; ++i) {
        last = proc.process_point(1761058800ULL + i, 500.0);
    }
    EXPECT_NEAR(last.moving_average, 500.0, 1e-9);

    // +4.0 is below 1% floor (5.0) -> not an anomaly
    AnalysisResult small_move = proc.process_point(1761058805ULL, 504.0);
    EXPECT_FALSE(small_move.is_anomaly);

    // +250.0 spike -> anomaly
    AnalysisResult spike = proc.process_point(1761058806ULL, 750.0);
    std::cout << "[DEBUG] mean=" << spike.moving_average
          << " anomaly=" << spike.is_anomaly << "\n";
    EXPECT_TRUE(spike.is_anomaly);
}

TEST(WindowStreamProcessorTest, RecalcIntervalMatchesInfrequentRecalc) {
    std::vector<DataPacket> packets;
    packets.reserve(60);
    for (int i = 0; i < 60; ++i) {
        double val = 50000.0 + (i % 7) * 1.5 - (i % 3) * 0.75;
        packets.push_back({static_cast<uint64_t>(1761058800 + i), 1, val});
    }

    WindowStreamProcessor frequent(10, 2.5, 0.0002, 5);
    WindowStreamProcessor infrequent(10, 2.5, 0.0002, 1000);

    auto res_a = frequent.process_stream(packets);
    auto res_b = infrequent.process_stream(packets);

    ASSERT_EQ(res_a.size(), packets.size());
    ASSERT_EQ(res_b.size(), packets.size());

    for (size_t i = 0; i < packets.size(); ++i) {
        EXPECT_EQ(res_a[i].timestamp, res_b[i].timestamp);
        EXPECT_NEAR(res_a[i].moving_average, res_b[i].moving_average, 1e-6);
        EXPECT_EQ(res_a[i].is_anomaly, res_b[i].is_anomaly);
    }
}

TEST(WindowStreamProcessorTest, ResetClearsStateAndAllowsReuse) {
    WindowStreamProcessor proc(5, 2.5);

    std::vector<DataPacket> batch1;
    for (int i = 0; i < 8; ++i) {
        batch1.push_back({static_cast<uint64_t>(1761058800 + i), 1, 100.0 + i});
    }
    auto out1 = proc.process_stream(batch1);
    EXPECT_EQ(out1.size(), 8u);

    proc.reset();

    std::vector<DataPacket> batch2;
    for (int i = 0; i < 8; ++i) {
        batch2.push_back({static_cast<uint64_t>(1761059000 + i), 1, 250.0});
    }
    auto out2 = proc.process_stream(batch2);
    ASSERT_EQ(out2.size(), 8u);
    EXPECT_NEAR(out2.back().moving_average, 250.0, 1e-9);
    EXPECT_FALSE(out2.back().is_anomaly);
}

TEST(WindowStreamProcessorTest, InvalidConstructorArgsThrow) {
    EXPECT_THROW(WindowStreamProcessor(0, 2.5, 0.0002, 100), std::invalid_argument);
    EXPECT_THROW(WindowStreamProcessor(10, 2.5, 0.0002, 0), std::invalid_argument);
}

TEST(EwmaStreamProcessorTest, ResetAndAnomalyDetection) {
    EwmaStreamProcessor ewma(0.2, 2.5, 0.0002);

    AnalysisResult first = ewma.process_point(1761058800ULL, 100.0);
    EXPECT_NEAR(first.moving_average, 100.0, 1e-9);
    EXPECT_FALSE(first.is_anomaly);

    ewma.reset();

    AnalysisResult after_reset = ewma.process_point(1761058900ULL, 250.0);
    EXPECT_NEAR(after_reset.moving_average, 250.0, 1e-9);
    EXPECT_FALSE(after_reset.is_anomaly);
}