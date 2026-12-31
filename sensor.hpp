#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>

#include <stdexcept>
#include <string>

namespace pulse::detail
{

[[noreturn]] inline void unimplemented(const char* file, int line,
                                       const char* function)
{
    throw std::logic_error(std::string("[TODO] ") + function + " at " + file +
                           ":" + std::to_string(line));
}

}  // namespace pulse::detail

#define PULSE_TODO() \
    ::pulse::detail::unimplemented(__FILE__, __LINE__, __func__)

namespace pulse
{

using Us = std::int64_t;
using Seq = std::uint32_t;
using Count = std::uint64_t;

using Clock = std::chrono::steady_clock;
using Deadline = Clock::time_point;

inline constexpr std::size_t sources = 3;

enum class Source : std::uint8_t
{
    Gyro,
    Wheel,
    Range
};

// Sensors share a microsecond clock but keep separate sequence numbers.
struct Sample
{
    Source source = Source::Gyro;
    Seq seq = 0;
    Us captured = 0;
    int value = 0;
    bool healthy = true;
};

enum class Policy
{
    Reject,
    ReplaceOldest,
    Wait
};

enum class Status
{
    Ok,
    Replaced,
    Full,
    Timeout,
    Closed,
    Aborted
};

enum class State
{
    Open,
    Draining,
    Aborted
};

struct Inventory
{
    State state = State::Open;
    std::size_t size = 0;
    std::size_t peak = 0;
    Count inserted = 0;
    Count popped = 0;
    Count evicted = 0;
    Count discarded = 0;
    std::size_t waiting_push = 0;
    std::size_t waiting_pop = 0;
};

class Inbox
{
 public:
    static constexpr std::size_t capacity = 32;

    Status push(const Sample& item, Policy policy,
                Deadline until = Deadline::max());
    Status pop(Sample& out, Deadline until = Deadline::max());

    void close();
    void abort();

    Inventory inventory() const;

 private:
    mutable std::mutex mutex_;
    std::condition_variable readable_;
    std::condition_variable writable_;

    std::array<Sample, capacity> data_{};
    std::size_t first_ = 0;
    Inventory info_{};
};

enum class Verdict
{
    Accepted,
    BadSource,
    BadValue,
    Future,
    Stale,
    Duplicate,
    Reordered,
    ClockRegression
};

struct Reading
{
    Sample raw{};
    Us age = 0;
    int filtered = 0;
    Seq missing = 0;
    bool near = false;
};

struct Result
{
    Verdict verdict = Verdict::BadSource;
    std::optional<Reading> reading{};
};

class Processor
{
 public:
    Result process(const Sample& item, Us now);

 private:
    struct Track
    {
        bool seen = false;
        Seq last_seq = 0;
        Us last_time = 0;
        std::array<int, 3> window{};
        unsigned count = 0;
        unsigned cursor = 0;
        bool near = false;
        unsigned clear_streak = 0;
    };

    std::array<Track, sources> tracks_{};
};

// Index pushes by Status and results by Verdict.
struct Totals
{
    std::array<Count, 6> pushes{};
    std::array<Count, 8> results{};
    Count missing = 0;
    Count near_samples = 0;
    Us max_age = 0;
};

class Meters
{
 public:
    void pushed(Status status);
    void processed(const Result& result);

    Totals snapshot() const;

 private:
    std::array<std::atomic<Count>, 6> pushes_{ { 0, 0, 0, 0, 0, 0 } };
    std::array<std::atomic<Count>, 8> results_{ { 0, 0, 0, 0, 0, 0, 0, 0 } };
    std::atomic<Count> missing_{ 0 };
    std::atomic<Count> near_{ 0 };
    std::atomic<Us> max_age_{ 0 };
};

struct Producer
{
    std::function<std::optional<Sample>()> next;
    Policy policy = Policy::Wait;
    Us wait_us = -1;  // -1 means wait indefinitely.
};

using Feeds = std::array<Producer, sources>;
using ReadClock = std::function<Us()>;
using Sink = std::function<void(const Reading&)>;

struct Report
{
    Inventory queue{};
    Totals totals{};
};

class Pipeline
{
 public:
    Report run(const Feeds& feeds, const ReadClock& now, const Sink& sink);
    void cancel();

    bool cancelled() const;
    Inventory inventory() const;
    Totals totals() const;

 private:
    Inbox inbox_;
    Meters meters_;

    std::atomic<bool> started_{ false };
    std::atomic<bool> stop_{ false };
    std::atomic<unsigned> remaining_{ static_cast<unsigned>(sources) };
};

#if defined(PULSE_ADVANCED)

struct Bundle
{
    // Items follow Source order, regardless of arrival time.
    std::array<Sample, sources> items{};
    Us skew = 0;
};

struct SyncStats
{
    Count matched = 0;
    Count unmatched = 0;
    Count late = 0;
    Count duplicate = 0;
    Count full = 0;
    Count invalid = 0;
    Count pending = 0;
};

class Synchronizer
{
 public:
    static constexpr std::size_t capacity = 8;
    static constexpr Us tolerance = 2500;

    bool add(const Sample& sample);
    std::optional<Bundle> next(Us watermark);

    SyncStats stats() const;

 private:
    std::array<std::array<Sample, capacity>, sources> buffers_{};
    std::array<std::size_t, sources> used_{};
    Us watermark_ = -1;
    SyncStats info_{};
};

struct Latest
{
    Count revision = 0;
    Source source = Source::Gyro;
    Seq seq = 0;
    Us captured = 0;
    int filtered = 0;
    bool near = false;
};

class Bulletin
{
 public:
    void publish(const Reading& reading);
    bool try_read(Latest& out, unsigned attempts) const;

 private:
    std::atomic<Count> version_{ 0 };
    std::atomic<Source> source_{ Source::Gyro };
    std::atomic<Seq> seq_{ 0 };
    std::atomic<Us> captured_{ 0 };
    std::atomic<int> filtered_{ 0 };
    std::atomic<bool> near_{ false };
};

#endif  // PULSE_ADVANCED

}  // namespace pulse
