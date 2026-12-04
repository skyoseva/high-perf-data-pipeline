#include "DataProcessor.hpp"
#include <stdexcept>

std::vector<AnalysisResult> StreamProcessor::process_stream(const std::vector<DataPacket>& packets)
{
    result_.clear();
    result_.reserve(packets.size());

    for(const auto& packet: packets)
        result_.emplace_back(process_point(packet.timestamp, packet.value));
    return result_;
}

WindowStreamProcessor::WindowStreamProcessor(size_t window_size, double threshold_multiplier, double min_percentage_floor, size_t recalc_interval)
    : window_size_(window_size), 
      threshold_multiplier_(threshold_multiplier),
      min_percentage_floor_(min_percentage_floor),
      recalc_interval_(recalc_interval),
      window_values_(window_size, 0.0),
      running_sum_(0.0),
      running_sq_sum_(0.0),
      updates_since_recalc_(0),
      count_(0),
      head_(0){
    if (window_size_ == 0) {
        throw std::invalid_argument("window_size must be greater than 0");
    }
    if (recalc_interval_ == 0) {
        throw std::invalid_argument("recalc_interval must be greater than 0");
    }
}

void WindowStreamProcessor::recompute_stats()
{
    double s = 0.0;
    double sq = 0.0;
    for (size_t i = 0; i < count_; ++i) {
        double v = window_values_[i];
        s += v;
        sq += v * v;
    }
    running_sum_ = s;
    running_sq_sum_ = sq;
    updates_since_recalc_ = 0;
}


AnalysisResult WindowStreamProcessor::process_point(uint64_t timestamp, double value)
{
    if (count_ == window_size_) {
        double evicted = window_values_[head_];
        running_sum_ -= evicted;
        running_sq_sum_ -= evicted * evicted;
    } else {
        ++count_;
    }

    window_values_[head_] = value;
    head_ = (head_ + 1) % window_size_;
    running_sum_ += value;
    running_sq_sum_ += value * value;

    ++updates_since_recalc_;
    if (updates_since_recalc_ >= recalc_interval_) {
        recompute_stats();
    }

    double reported_mean = value;
    bool is_anomaly = false;

    if (count_ == window_size_) {
        double n = static_cast<double>(window_size_);
        reported_mean = running_sum_ / n;

        double variance = (running_sq_sum_ / n) - (reported_mean * reported_mean);
        if (variance < 0.0) {
            variance = 0.0; // Guard against tiny negative float rounding
        }
        double stddev = std::sqrt(variance);

        double percentage_floor = reported_mean * min_percentage_floor_;
        double effective_stddev = std::max(stddev, std::max(percentage_floor, 1e-5));

        if (std::abs(reported_mean - value) > (effective_stddev * threshold_multiplier_)) {
            is_anomaly = true;
        }
    }

    return {timestamp, reported_mean, is_anomaly};
}

void WindowStreamProcessor::reset()
{
    window_values_.assign(window_size_, 0.0);
    running_sum_ = 0;
    result_.clear();
    running_sq_sum_ = 0;
    updates_since_recalc_ = 0;
    count_ = 0;
    head_ = 0;
}

EwmaStreamProcessor::EwmaStreamProcessor(double alpha, double threshold_multiplier,double min_percentage_floor)
    : alpha_(alpha), threshold_multiplier_(threshold_multiplier), current_ema_(0.0), current_deviation_(0.0), initialized_(false), min_percentage_floor_(min_percentage_floor) {}

AnalysisResult EwmaStreamProcessor::process_point(uint64_t timestamp, double value) {
    bool is_anomaly = false;

    if (!initialized_) {
        current_ema_ = value;
        current_deviation_ = 1.0;
        initialized_ = true;
        return {timestamp, current_ema_, false};
    }

    double residual = std::abs(value - current_ema_);
    double percentage_floor = current_ema_ * min_percentage_floor_;
    double min_floor = std::max(percentage_floor, 1e-5);
    double effective_deviation = std::max(current_deviation_, min_floor);

    if (residual > (effective_deviation * threshold_multiplier_)) {
        is_anomaly = true;
    }

    if (!is_anomaly) {
        current_ema_ = alpha_ * value + (1.0 - alpha_) * current_ema_;
        current_deviation_ = alpha_ * residual + (1.0 - alpha_) * current_deviation_;
    }

    return {timestamp, current_ema_, is_anomaly};
}

void EwmaStreamProcessor::reset() {
    current_ema_ = 0.0;
    current_deviation_ = 0.0;
    initialized_ = false;
    result_.clear();
}

