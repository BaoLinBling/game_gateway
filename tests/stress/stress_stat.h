#ifndef TESTS_STRESS_STRESS_STAT_H
#define TESTS_STRESS_STRESS_STAT_H

#include <deque>
#include <mutex>

extern std::deque<uint64_t> rtt_samples;
extern std::mutex rtt_mutex;

double CalcP99Ms();


#endif