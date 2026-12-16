#pragma once

namespace mooncake::store::metrics {

class Counter;
class Gauge;
class DoubleGauge;
class Histogram;
template <typename MetricT>
class Family;

}  // namespace mooncake::store::metrics

#define MC_DECLARE_COUNTER(var) extern ::mooncake::store::metrics::Counter var
#define MC_DECLARE_GAUGE(var) extern ::mooncake::store::metrics::Gauge var
#define MC_DECLARE_DOUBLE_GAUGE(var) \
    extern ::mooncake::store::metrics::DoubleGauge var
#define MC_DECLARE_HISTOGRAM(var) \
    extern ::mooncake::store::metrics::Histogram var
#define MC_DECLARE_FAMILY(var, MetricT) \
    extern ::mooncake::store::metrics::Family<MetricT> var
