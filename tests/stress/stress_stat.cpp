#include "stress_stat.h"
#include <algorithm>
#include <vector>
#include <mutex>
#include <deque>


extern std::deque<uint64_t> rtt_samples;
extern std::mutex rtt_mutex;
extern std::deque<uint64_t> game_rpc_rtt_samples;
extern std::mutex game_rpc_rtt_mutex;

double CalcP99Ms()
{
    std::vector<uint64_t> samples;
    {
        std::lock_guard<std::mutex> lock(rtt_mutex);
        samples.assign(rtt_samples.begin(), rtt_samples.end());
    }
    if (samples.empty())
        return 0.0;
    std::sort(samples.begin(), samples.end());
    size_t idx = static_cast<size_t>(samples.size() * 0.99);
    if (idx >= samples.size())
        idx = samples.size() - 1;
    return samples[idx] / 1000.0;
}
double CalcRpcP99Ms()
{
    std::vector<uint64_t> samples;

    {
        std::lock_guard<std::mutex> lock(game_rpc_rtt_mutex);

        samples.assign(
            game_rpc_rtt_samples.begin(),
            game_rpc_rtt_samples.end());
    }

    if (samples.empty())
    {
        return 0.0;
    }

    std::sort(samples.begin(), samples.end());

    size_t idx =
        static_cast<size_t>(samples.size() * 0.99);

    if (idx >= samples.size())
    {
        idx = samples.size() - 1;
    }

    return samples[idx] / 1000.0;
}