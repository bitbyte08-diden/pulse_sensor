#include "sensor.hpp"

#include <algorithm>
#include <exception>
#include <limits>
#include <thread>
#include <utility>

namespace pulse
{

// Step 1 | Bounded FIFO queue and shutdown
Status Inbox::push(const Sample& item, Policy policy, Deadline until)
{
    // PULSE_TODO();
    std::unique_lock<std::mutex> lock(mutex_);
    switch (info_.state)
    {
    case State::Open: {
        if (info_.size >= capacity) {
            switch (policy)
            {
            case Policy::Reject:
                return Status::Full;
            case Policy::ReplaceOldest:
                data_[(first_+info_.size)%capacity] = item;
                first_ = (first_+1)%capacity;
                info_.inserted++;
                info_.evicted++;
                return Status::Replaced;
            case Policy::Wait:
                info_.waiting_push++;
                while(writable_.wait_until(lock, until) != std::cv_status::timeout) {
                    switch (info_.state)
                    {
                    case State::Aborted:
                        info_.waiting_push--;
                        return Status::Aborted;
                    case State::Draining:
                        info_.waiting_push--;
                        return Status::Closed;
                    case State::Open: break;
                    }
                    if (info_.size >= capacity)
                        continue;
                    info_.waiting_push--;
                    data_[(first_+info_.size++)%capacity] = item;
                    info_.inserted++;
                    lock.unlock();
                    readable_.notify_all();
                    return Status::Ok;
                }
                info_.waiting_push--;
                return Status::Timeout;
            }
        }
        data_[(first_+info_.size++)%capacity] = item;
        info_.peak = std::max(info_.size, info_.peak);
        info_.inserted++;
        lock.unlock();
        readable_.notify_all();
        return Status::Ok;
        
    }
    case State::Draining:
        return Status::Closed;
    case State::Aborted:
        break;
    }
    return Status::Aborted;
}

Status Inbox::pop(Sample& out, Deadline until)
{
    // PULSE_TODO();
    std::unique_lock<std::mutex> lock(mutex_);
    switch (info_.state)
    {
    case State::Open: {
        if (info_.size) {
            out = data_[first_];
            first_ = (first_+1)%capacity;
            info_.size--;
            info_.popped++;
            lock.unlock();
            writable_.notify_all();
            return Status::Ok;
        }
        info_.waiting_pop++;
        do {
            if (info_.size) {
                info_.waiting_pop--;
                out = data_[first_];
                first_ = (first_+1)%capacity;
                info_.size--;
                info_.popped++;
                lock.unlock();
                writable_.notify_all();
                return Status::Ok;
            }
            switch (info_.state)
            {
            case State::Aborted:
                info_.waiting_pop--;
                return Status::Aborted;
            case State::Draining:
                info_.waiting_pop--;
                return Status::Closed;
            case State::Open:
                break;
            }
        } while (readable_.wait_until(lock, until) != std::cv_status::timeout);
        info_.waiting_pop--;
        return Status::Timeout;
    }
    case State::Draining:
        if (info_.size) {
            out = data_[first_];
            first_ = (first_+1)%capacity;
            info_.size--;
            info_.popped++;
            return Status::Ok;
        } else
            return Status::Closed;
    case State::Aborted:
        break;
    }
    return Status::Aborted;
}

void Inbox::close()
{
    // PULSE_TODO();
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (info_.state == State::Open)
            info_.state = State::Draining;
    }
    writable_.notify_all();
    readable_.notify_all();

}

void Inbox::abort()
{
    // PULSE_TODO();
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (info_.state == State::Open || info_.state == State::Draining) {
            info_.state = State::Aborted;
            info_.discarded += info_.size;
            data_ = {};
            info_.size = 0;
        }
    }
    writable_.notify_all();
    readable_.notify_all();
}

Inventory Inbox::inventory() const
{
    // PULSE_TODO();
    std::lock_guard<std::mutex> lock(mutex_);
    return info_;
}

// Step 2 | Sample validation, filtering and proximity detection
Result Processor::process(const Sample& item, Us now)
{
    static constexpr const std::pair<std::pair<int, int>, int> sources_verdict[] = {
        {{-2'000'000, 2'000'000}, 10000},
        {{-6000, 6000}, 30'000},
        {{20, 30000}, 100000}
    };
    // PULSE_TODO();
    auto index = static_cast<int>(item.source);
    if (index < 0 || index > 2)
        return { Verdict::BadSource, std::nullopt };
    auto &track = tracks_[index];
    auto delta = item.seq - track.last_seq;
    if (!item.healthy || item.captured < 0 || now < 0)
        return { Verdict::BadValue, std::nullopt };
    if (auto range = sources_verdict[index].first; item.value < range.first || item.value > range.second)
        return { Verdict::BadValue, std::nullopt };
    if (item.captured > now)
        return { Verdict::Future, std::nullopt };
    if (now - item.captured > sources_verdict[index].second)
        return { Verdict::Stale, std::nullopt };
    if (track.seen) { 
        if (delta == 0)
            return { Verdict::Duplicate, std::nullopt };
        if (delta >= 1U<<31)
            return { Verdict::Reordered, std::nullopt };
        if (track.last_time >= item.captured)
            return { Verdict::ClockRegression, std::nullopt };
    } else {
        delta = 0;
    }

    Reading r;
    r.raw = item;
    r.age = now - item.captured;
    if (delta) {
        r.missing = delta - 1;
        if (auto range = sources_verdict[index]; r.missing > 0 || item.captured - track.last_time > range.second) {
            track.window = {};
            track.count = 0;
            track.cursor = 0;
            track.clear_streak = 0;
        }
    } else {
        r.missing = 0;
    }

    if (track.count < 3) {
        track.window[(track.cursor + track.count) % 3] = item.value;
        track.count++;
    } else {
        track.window[(track.cursor + track.count) % 3] = item.value;
        track.cursor = (track.cursor+1)%3;
    }

    if (track.count < 3) {
        r.filtered = item.value;
    } else {
        r.filtered = track.window[0] + track.window[1] + track.window[2] 
            - std::max(track.window[0], std::max(track.window[1], track.window[2])) 
            - std::min(track.window[0], std::min(track.window[1], track.window[2]));
    }

    if (item.source == Source::Range) {
        if (item.value <= 350) {
            track.near = true;
            track.clear_streak = 0;
        } else if (item.value >= 450) {
            track.clear_streak++;
            if (track.clear_streak >= 3) {
                track.near = false;
            }
        } else {
            track.clear_streak = 0;
        }
    }

    track.last_seq = item.seq;
    track.last_time = item.captured;
    track.seen = true;
    
    r.near = track.near;

    return {Verdict::Accepted, r};
}

// Step 3 | Atomic counters and peak age
void Meters::pushed(Status status)
{
    // PULSE_TODO();
    pushes_[static_cast<std::size_t>(status)].fetch_add(1);
}

void Meters::processed(const Result& result)
{
    // PULSE_TODO();
    results_[static_cast<std::size_t>(result.verdict)].fetch_add(1);
    if (auto reading = result.reading; reading.has_value()) {
        auto max_age = max_age_.load();
        while(max_age_.compare_exchange_weak(max_age, std::max(max_age, reading->age))) {
            if (max_age == std::max(max_age, reading->age)) break;
        }
        missing_.fetch_add(reading->missing);
        near_.fetch_add(reading->near);
    }
}

Totals Meters::snapshot() const
{
    // PULSE_TODO();
    Totals t;
    for (std::size_t i = 0; i < 6; i++) {
        t.pushes[i] = pushes_[i].load();
    }
    for (std::size_t i = 0; i < 8; i++) {
        t.results[i] = results_[i].load();
    }
    t.near_samples = near_.load();
    t.max_age = max_age_.load();
    t.missing = missing_.load();
    
    return t;
}

// Step 4 | Producer and consumer lifetimes
Report Pipeline::run(const Feeds& feeds, const ReadClock& now, const Sink& sink)
{
    // PULSE_TODO();
    if (!(now && sink))
        throw std::invalid_argument("");
    for (auto feed: feeds) {
        if (!(feed.next && feed.wait_us >= -1 && feed.wait_us <= 1000000)) 
            throw std::invalid_argument("");
    }
    if (started_.exchange(true))
        throw std::logic_error("");
    if (stop_) {
        return {inventory(), totals()};
    }
    std::exception_ptr e_ptr;
    std::vector<std::thread> threads;
    std::mutex thread_mutex_;
    Processor p;
    try {
        for (const auto& feed: feeds) {
            threads.push_back(std::thread([&]() {
                try {
                    for (;;) {
                        if (stop_) break;
                        auto data = feed.next();
                        if (stop_) break;
                        if (!data.has_value()) break;

                        auto time = Deadline::max();
                        if (feed.wait_us != -1) time = Clock::now() + std::chrono::microseconds(feed.wait_us);
                        auto status = inbox_.push(*data, feed.policy, time);
                        meters_.pushed(status);
                        if (status == Status::Closed || status == Status::Aborted) break;
                    }
                    remaining_.fetch_add(-1);
                    if (remaining_.load() == 0) {
                        inbox_.close();
                    }
                } catch (...) {
                    std::lock_guard<std::mutex> lock(thread_mutex_);
                    if (!e_ptr) e_ptr = std::current_exception();
                    remaining_.fetch_add(-1);
                    cancel();
                }
            }));
        }

        threads.push_back(std::thread([&]() {
            try {
                for (;;) {
                    Sample data;
                    auto status = inbox_.pop(data);
                    if (status == Status::Closed || status == Status::Aborted) break;
                    auto n = now();
                    auto result = p.process(data, n);
                    meters_.processed(result);
                    if (result.verdict == Verdict::Accepted) {
                        sink(*result.reading);
                    }
                }
            } catch (...) {
                std::lock_guard<std::mutex> lock(thread_mutex_);
                if (!e_ptr) e_ptr = std::current_exception();
                cancel();
            }
        }));
    } catch (...) {
        std::lock_guard<std::mutex> lock(thread_mutex_);
        if (!e_ptr) e_ptr = std::current_exception(); 
        cancel();
    }
    for (auto& thread: threads) {
        if(thread.joinable()) thread.join();
    }
    if (e_ptr) std::rethrow_exception(e_ptr);

    return {inventory(), totals()};
}

void Pipeline::cancel()
{
    // PULSE_TODO();
    stop_.exchange(true);
    inbox_.abort();
}

bool Pipeline::cancelled() const
{
    // PULSE_TODO();
    return stop_;
}

Inventory Pipeline::inventory() const
{
    // PULSE_TODO();
    return inbox_.inventory();
}

Totals Pipeline::totals() const
{
    // PULSE_TODO();
    return meters_.snapshot();
}

#if defined(PULSE_ADVANCED)

// Step 5 | Synchronization by capture time
bool Synchronizer::add([[maybe_unused]] const Sample& sample)
{
    PULSE_TODO();
}

std::optional<Bundle> Synchronizer::next([[maybe_unused]] Us watermark)
{
    PULSE_TODO();
}

SyncStats Synchronizer::stats() const
{
    PULSE_TODO();
}

// Step 6 | Publishing the latest reading
void Bulletin::publish([[maybe_unused]] const Reading& reading)
{
    PULSE_TODO();
}

bool Bulletin::try_read([[maybe_unused]] Latest& out,
                        [[maybe_unused]] unsigned attempts) const
{
    PULSE_TODO();
}

#endif  // PULSE_ADVANCED

}  // namespace pulse

// Do not modify the code below. It contains the tests and sensor simulator.

#undef PULSE_TODO

#include <iostream>
#include <string_view>
#include <vector>

#if defined(PULSE_TESTS)

#include <numeric>
#include <type_traits>

namespace test
{

struct Case
{
    std::string_view name;
    void (*run)();
};

inline std::vector<Case>& cases()
{
    static std::vector<Case> all;
    return all;
}

struct Register
{
    Register(std::string_view name, void (*run)())
    {
        cases().push_back({ name, run });
    }
};

[[noreturn]] inline void fail(int line, const char* expression)
{
    throw std::runtime_error("line " + std::to_string(line) + ": " +
                             expression);
}

template <typename T>
std::string show(const T& value)
{
    if constexpr (std::is_enum_v<T>)
    {
        return std::to_string(static_cast<int>(value));
    }
    else if constexpr (std::is_arithmetic_v<T>)
    {
        return std::to_string(value);
    }
    else
    {
        return "?";
    }
}

template <typename T, typename U>
void equal(const T& actual, const U& expected, const char* actual_expr,
           const char* expected_expr, int line)
{
    if (actual == expected)
    {
        return;
    }
    throw std::runtime_error(
        "line " + std::to_string(line) + ": " + actual_expr + " = " +
        show(actual) + ", expected " + expected_expr + " = " + show(expected));
}

}  // namespace test

#define TEST_CASE(name)                                        \
    static void name();                                        \
    static const test::Register register_##name(#name, &name); \
    static void name()

#define CHECK(expr)                      \
    do                                   \
    {                                    \
        if (!(expr))                     \
            test::fail(__LINE__, #expr); \
    } while (false)

#define CHECK_EQ(actual, expected) \
    test::equal((actual), (expected), #actual, #expected, __LINE__)

int main(int argc, char** argv)
{
    if (argc > 2)
    {
        std::cerr << "pulse_tests [--list|test_name|prefix]\n";
        return 2;
    }

    const std::string_view filter = argc == 2 ? argv[1] : "";
    if (filter == "--list")
    {
        for (const auto& item : test::cases())
        {
            std::cout << item.name << '\n';
        }
        return 0;
    }

    const bool exact = std::any_of(
        test::cases().begin(), test::cases().end(),
        [&](const test::Case& item) { return item.name == filter; });

    unsigned count = 0;
    unsigned passed = 0;
    for (const auto& item : test::cases())
    {
        const bool matches =
            exact ? item.name == filter : item.name.find(filter) == 0;
        if (!matches)
        {
            continue;
        }

        ++count;
        try
        {
            item.run();
            ++passed;
            std::cout << "[PASS] " << item.name << '\n';
        }
        catch (const std::exception& e)
        {
            std::cerr << "[FAIL] " << item.name << "  " << e.what() << '\n';
        }
        catch (...)
        {
            std::cerr << "[FAIL] " << item.name << "  unknown exception\n";
        }
    }

    if (count == 0)
    {
        std::cerr << "No matching test: " << filter << '\n';
        return 2;
    }

    std::cout << passed << '/' << count << " passed\n";
    return count == passed ? 0 : 1;
}

namespace
{

using namespace pulse;

// Bound the wait so a missing wakeup fails the test.
template <typename Fn>
bool await_condition(Fn condition)
{
    const auto limit = Clock::now() + std::chrono::seconds(3);
    while (!condition())
    {
        if (Clock::now() >= limit)
        {
            return false;
        }
        std::this_thread::yield();
    }
    return true;
}

struct Errors
{
    std::mutex lock;
    std::exception_ptr first;

    template <typename Fn>
    void capture(Fn fn)
    {
        try
        {
            fn();
        }
        catch (...)
        {
            std::lock_guard<std::mutex> guard(lock);
            if (!first)
            {
                first = std::current_exception();
            }
        }
    }

    void rethrow() const
    {
        if (first)
        {
            std::rethrow_exception(first);
        }
    }
};

// Step 1 | Bounded FIFO queue and shutdown
// Derive every field from the ID to catch mixed or partial copies.
Sample queue_item(Seq id)
{
    return { static_cast<Source>(id % 3), id, static_cast<Us>(id) * 17,
             static_cast<int>(id % 100000) - 1700, id % 5 != 0 };
}

void queue_verify_item(const Sample& item, Seq id)
{
    const auto expected = queue_item(id);
    CHECK_EQ(item.source, expected.source);
    CHECK_EQ(item.seq, expected.seq);
    CHECK_EQ(item.captured, expected.captured);
    CHECK_EQ(item.value, expected.value);
    CHECK_EQ(item.healthy, expected.healthy);
}

void queue_verify_balance(const Inventory& info)
{
    CHECK(info.size <= info.peak);
    CHECK(info.peak <= Inbox::capacity);
    CHECK_EQ(info.inserted,
             info.popped + info.evicted + info.discarded + info.size);
}

void queue_fill(Inbox& inbox)
{
    for (Seq i = 0; i < Inbox::capacity; ++i)
    {
        CHECK_EQ(inbox.push(queue_item(i), Policy::Reject), Status::Ok);
    }
}

TEST_CASE(queue_initial_inventory_and_empty_read)
{
    Inbox inbox;
    CHECK_EQ(Inbox::capacity, 32u);

    const auto info = inbox.inventory();
    CHECK_EQ(info.state, State::Open);
    CHECK_EQ(info.size, 0u);
    CHECK_EQ(info.peak, 0u);
    CHECK_EQ(info.inserted, 0u);
    CHECK_EQ(info.waiting_push, 0u);
    CHECK_EQ(info.waiting_pop, 0u);
    queue_verify_balance(info);
    auto item = queue_item(99);
    CHECK_EQ(inbox.pop(item, Deadline::min()), Status::Timeout);
    queue_verify_item(item, 99);
}

TEST_CASE(queue_preserves_payload_and_fifo)
{
    Inbox inbox;
    for (Seq i : { 90u, 1u, 3u, 3u })
    {
        auto item = queue_item(i);
        CHECK_EQ(inbox.push(item, Policy::ReplaceOldest), Status::Ok);
        item = {};
    }
    for (Seq i : { 90u, 1u, 3u, 3u })
    {
        Sample item{};
        CHECK_EQ(inbox.pop(item, Clock::now()), Status::Ok);
        queue_verify_item(item, i);
    }

    const auto info = inbox.inventory();
    CHECK_EQ(info.peak, 4u);
    CHECK_EQ(info.popped, 4u);

    queue_verify_balance(info);
}

TEST_CASE(queue_reject_preserves_full_queue)
{
    Inbox inbox;
    queue_fill(inbox);
    CHECK_EQ(inbox.push(queue_item(600), Policy::Reject), Status::Full);

    const auto info = inbox.inventory();
    CHECK_EQ(info.size, Inbox::capacity);
    CHECK_EQ(info.inserted, Inbox::capacity);
    CHECK_EQ(info.evicted, 0u);
    for (Seq i = 0; i < Inbox::capacity; ++i)
    {
        Sample item{};
        CHECK_EQ(inbox.pop(item, Clock::now()), Status::Ok);
        queue_verify_item(item, i);
    }
}

TEST_CASE(queue_replace_oldest_wraps_and_counts)
{
    Inbox inbox;
    queue_fill(inbox);
    for (Seq i = Inbox::capacity; i < 500; ++i)
    {
        CHECK_EQ(inbox.push(queue_item(i), Policy::ReplaceOldest),
                 Status::Replaced);
    }
    for (Seq i = 500 - Inbox::capacity; i < 500; ++i)
    {
        Sample item{};
        CHECK_EQ(inbox.pop(item, Clock::now()), Status::Ok);
        queue_verify_item(item, i);
    }

    const auto info = inbox.inventory();
    CHECK_EQ(info.inserted, 500u);
    CHECK_EQ(info.evicted, 500 - Inbox::capacity);
    CHECK_EQ(info.peak, Inbox::capacity);

    queue_verify_balance(info);
}

TEST_CASE(queue_mixed_policies_match_fifo_model)
{
    Inbox inbox;
    std::vector<Seq> model;
    Count accepted = 0;
    Count evicted = 0;
    Count consumed = 0;

    for (Seq i = 0; i < 600; ++i)
    {
        if (i % 4 == 3)
        {
            Sample item{};
            CHECK_EQ(inbox.pop(item, Deadline::min()), Status::Ok);
            queue_verify_item(item, model.front());
            model.erase(model.begin());
            ++consumed;
        }
        else
        {
            const auto policy = i % 4 == 0   ? Policy::Wait
                                : i % 4 == 1 ? Policy::ReplaceOldest
                                             : Policy::Reject;
            const auto status =
                inbox.push(queue_item(i), policy, Deadline::min());
            if (model.size() == Inbox::capacity &&
                policy != Policy::ReplaceOldest)
            {
                CHECK_EQ(status, policy == Policy::Wait ? Status::Timeout
                                                        : Status::Full);
            }
            else
            {
                if (model.size() == Inbox::capacity)
                {
                    CHECK_EQ(status, Status::Replaced);
                    model.erase(model.begin());
                    ++evicted;
                }
                else
                {
                    CHECK_EQ(status, Status::Ok);
                }
                model.push_back(i);
                ++accepted;
            }
        }
        const auto info = inbox.inventory();
        queue_verify_balance(info);
        CHECK_EQ(info.size, model.size());
        CHECK_EQ(info.inserted, accepted);
        CHECK_EQ(info.evicted, evicted);
        CHECK_EQ(info.popped, consumed);
    }
}

TEST_CASE(queue_deadline_only_matters_while_blocked)
{
    Inbox inbox;
    CHECK_EQ(inbox.push(queue_item(5), Policy::Wait, Deadline::min()),
             Status::Ok);
    Sample item{};
    CHECK_EQ(inbox.pop(item, Deadline::min()), Status::Ok);
    queue_verify_item(item, 5);
    queue_fill(inbox);
    CHECK_EQ(inbox.push(item, Policy::Wait, Deadline::min()), Status::Timeout);
    CHECK_EQ(inbox.push(item, Policy::Reject, Deadline::min()), Status::Full);
    CHECK_EQ(inbox.push(item, Policy::ReplaceOldest, Deadline::min()),
             Status::Replaced);
}

TEST_CASE(queue_read_timeout_preserves_output_and_counters)
{
    Inbox inbox;
    auto item = queue_item(885);
    const auto deadline = Clock::now() + std::chrono::milliseconds(2);
    CHECK_EQ(inbox.pop(item, deadline), Status::Timeout);
    CHECK(Clock::now() >= deadline);
    queue_verify_item(item, 885);

    const auto info = inbox.inventory();
    CHECK_EQ(info.waiting_pop, 0u);
    CHECK_EQ(info.popped, 0u);

    queue_verify_balance(info);
}

TEST_CASE(queue_write_timeout_preserves_full_queue)
{
    Inbox inbox;
    queue_fill(inbox);
    const auto deadline = Clock::now() + std::chrono::milliseconds(2);
    CHECK_EQ(inbox.push(queue_item(77), Policy::Wait, deadline),
             Status::Timeout);
    CHECK(Clock::now() >= deadline);

    const auto info = inbox.inventory();
    CHECK_EQ(info.waiting_push, 0u);
    CHECK_EQ(info.inserted, Inbox::capacity);
    CHECK_EQ(info.size, Inbox::capacity);
    Sample item{};
    CHECK_EQ(inbox.pop(item, Deadline::min()), Status::Ok);
    queue_verify_item(item, 0);
}

TEST_CASE(queue_close_is_idempotent_and_drains)
{
    Inbox inbox;
    queue_fill(inbox);
    inbox.close();
    inbox.close();
    CHECK_EQ(inbox.inventory().state, State::Draining);
    Sample item{};
    for (Seq i = 0; i < Inbox::capacity; ++i)
    {
        CHECK_EQ(inbox.pop(item, Deadline::min()), Status::Ok);
        queue_verify_item(item, i);
    }
    CHECK_EQ(inbox.pop(item, Deadline::min()), Status::Closed);
    queue_verify_item(item, Inbox::capacity - 1);

    const auto info = inbox.inventory();
    CHECK_EQ(info.state, State::Draining);
    CHECK_EQ(info.popped, Inbox::capacity);
    CHECK_EQ(info.discarded, 0u);

    queue_verify_balance(info);
}

TEST_CASE(queue_abort_discards_only_pending_items)
{
    Inbox inbox;
    queue_fill(inbox);
    CHECK_EQ(inbox.push(queue_item(33), Policy::ReplaceOldest),
             Status::Replaced);
    Sample item{};
    CHECK_EQ(inbox.pop(item, Clock::now()), Status::Ok);
    inbox.abort();
    inbox.abort();
    inbox.close();

    const auto info = inbox.inventory();
    CHECK_EQ(info.state, State::Aborted);
    CHECK_EQ(info.size, 0u);
    CHECK_EQ(info.peak, Inbox::capacity);
    CHECK_EQ(info.discarded, Inbox::capacity - 1);
    CHECK_EQ(info.evicted, 1u);
    CHECK_EQ(info.popped, 1u);

    queue_verify_balance(info);
}

TEST_CASE(queue_abort_interrupts_drain)
{
    Inbox inbox;
    CHECK_EQ(inbox.push(queue_item(11), Policy::Wait), Status::Ok);
    CHECK_EQ(inbox.push(queue_item(12), Policy::Wait), Status::Ok);
    inbox.close();
    Sample item{};
    CHECK_EQ(inbox.pop(item, Deadline::min()), Status::Ok);
    inbox.abort();
    CHECK_EQ(inbox.pop(item, Deadline::min()), Status::Aborted);
    queue_verify_item(item, 11);
    CHECK_EQ(inbox.inventory().discarded, 1u);
    queue_verify_balance(inbox.inventory());
}

TEST_CASE(queue_terminal_status_overrides_policy_and_deadline)
{
    for (bool full : { false, true })
    {
        Inbox inbox;
        if (full)
        {
            queue_fill(inbox);
        }
        inbox.close();
        for (auto policy :
             { Policy::Reject, Policy::Wait, Policy::ReplaceOldest })
        {
            CHECK_EQ(inbox.push(queue_item(3), policy, Deadline::min()),
                     Status::Closed);
        }
        inbox.abort();
        auto item = queue_item(9);
        for (auto policy :
             { Policy::Reject, Policy::Wait, Policy::ReplaceOldest })
        {
            CHECK_EQ(inbox.push(queue_item(3), policy, Deadline::min()),
                     Status::Aborted);
        }
        CHECK_EQ(inbox.pop(item, Deadline::min()), Status::Aborted);
        queue_verify_item(item, 9);
        queue_verify_balance(inbox.inventory());
    }
}

// Join all workers before propagating the first exception.
template <std::size_t N, typename Worker, typename Main>
void queue_group(Worker worker, Main main_work)
{
    Errors errors;
    std::array<std::thread, N> threads;
    errors.capture([&] {
        for (std::size_t i = 0; i < N; ++i)
        {
            threads[i] =
                std::thread([&, i] { errors.capture([&] { worker(i); }); });
        }
        main_work();
    });
    for (auto& t : threads)
    {
        if (t.joinable())
        {
            t.join();
        }
    }
    errors.rethrow();
}

// Wait until every worker is blocked before triggering the wakeup.
template <std::size_t N>
void queue_blocked(bool pushing, Status expected)
{
    Inbox inbox;
    CHECK_EQ(inbox.inventory().state, State::Open);
    if (pushing)
    {
        queue_fill(inbox);
    }

    std::array<Status, N> results{};
    std::array<Sample, N> samples{};
    std::atomic<std::size_t> returned{ 0 };
    bool reached = false;

    queue_group<N>(
        [&](std::size_t i) {
            const auto deadline = Clock::now() + std::chrono::seconds(5);
            samples[i] = queue_item(900);
            try
            {
                results[i] =
                    pushing ? inbox.push(samples[i], Policy::Wait, deadline)
                            : inbox.pop(samples[i], deadline);
            }
            catch (...)
            {
                ++returned;
                throw;
            }
            ++returned;
        },
        [&] {
            reached = await_condition([&] {
                          const auto info = inbox.inventory();
                          const auto waiting =
                              pushing ? info.waiting_push : info.waiting_pop;
                          return returned.load() || waiting == N;
                      }) &&
                      !returned.load();

            if (expected == Status::Closed)
            {
                inbox.close();
            }
            else if (expected == Status::Aborted)
            {
                inbox.abort();
            }
            else if (pushing)
            {
                Sample item{};
                CHECK_EQ(inbox.pop(item, Clock::now()), Status::Ok);
                queue_verify_item(item, 0);
            }
            else
            {
                CHECK_EQ(inbox.push(queue_item(71), Policy::Reject),
                         Status::Ok);
            }
            CHECK(await_condition([&] { return returned.load() == N; }));
        });

    CHECK(reached);
    for (std::size_t i = 0; i < N; ++i)
    {
        CHECK_EQ(results[i], expected);
        if (!pushing)
        {
            queue_verify_item(samples[i], expected == Status::Ok ? 71 : 900);
        }
    }

    const auto info = inbox.inventory();
    CHECK_EQ(info.waiting_push, 0u);
    CHECK_EQ(info.waiting_pop, 0u);
    CHECK_EQ(info.size,
             pushing && expected != Status::Aborted ? Inbox::capacity : 0u);

    queue_verify_balance(info);
    if (pushing && expected == Status::Ok)
    {
        Sample item{};
        for (std::size_t i = 0; i < Inbox::capacity; ++i)
        {
            CHECK_EQ(inbox.pop(item, Clock::now()), Status::Ok);
        }
        queue_verify_item(item, 900);
    }
}

TEST_CASE(queue_push_wakes_reader)
{
    queue_blocked<1>(false, Status::Ok);
}

TEST_CASE(queue_pop_wakes_writer)
{
    queue_blocked<1>(true, Status::Ok);
}

TEST_CASE(queue_close_wakes_all_readers)
{
    queue_blocked<4>(false, Status::Closed);
}

TEST_CASE(queue_close_wakes_all_writers)
{
    queue_blocked<4>(true, Status::Closed);
}

TEST_CASE(queue_abort_wakes_all_readers)
{
    queue_blocked<4>(false, Status::Aborted);
}

TEST_CASE(queue_abort_wakes_all_writers)
{
    queue_blocked<4>(true, Status::Aborted);
}

TEST_CASE(queue_mpmc_exactly_once_and_consistent_snapshots)
{
    Inbox inbox;
    CHECK_EQ(inbox.inventory().state, State::Open);
    constexpr std::size_t width = 3;
    constexpr std::size_t count = 3000;
    std::array<std::vector<Seq>, width> streams;
    const auto until = Clock::now() + std::chrono::seconds(5);
    queue_group<2 * width>(
        [&](std::size_t i) {
            if (i < width)
            {
                for (Seq n = 0; n < count; ++n)
                {
                    const auto id = static_cast<Seq>(i * count + n);
                    CHECK_EQ(inbox.push(queue_item(id), Policy::Wait, until),
                             Status::Ok);
                    if (n % 31 == 0)
                    {
                        queue_verify_balance(inbox.inventory());
                    }
                }
            }
            else
            {
                auto& stream = streams[i - width];
                for (std::size_t n = 0; n < count; ++n)
                {
                    Sample item{};
                    CHECK_EQ(inbox.pop(item, until), Status::Ok);
                    queue_verify_item(item, item.seq);
                    stream.push_back(item.seq);
                    if (n % 47 == 0)
                    {
                        queue_verify_balance(inbox.inventory());
                    }
                }
            }
        },
        [] {});
    std::array<bool, width * count> seen{};
    for (const auto& stream : streams)
    {
        for (auto id : stream)
        {
            CHECK(id < seen.size());
            CHECK(!seen[id]);
            seen[id] = true;
        }
    }

    const auto info = inbox.inventory();
    CHECK_EQ(info.size, 0u);
    CHECK_EQ(info.inserted, seen.size());
    CHECK_EQ(info.popped, seen.size());

    queue_verify_balance(info);
}

TEST_CASE(queue_close_abort_race_never_reopens)
{
    Inbox inbox;
    queue_fill(inbox);
    queue_group<6>(
        [&](std::size_t i) {
            for (int n = 0; n < 100; ++n)
            {
                if (i % 2)
                {
                    inbox.close();
                }
                else
                {
                    inbox.abort();
                }
                queue_verify_balance(inbox.inventory());
            }
        },
        [] {});

    const auto info = inbox.inventory();
    CHECK_EQ(info.state, State::Aborted);
    CHECK_EQ(info.discarded, Inbox::capacity);
    CHECK_EQ(info.size, 0u);

    queue_verify_balance(info);
}

// Step 2 | Sample validation, filtering and proximity detection
Reading signal_accept(Processor& processor, Sample item, Us age = 0)
{
    const auto result = processor.process(item, item.captured + age);
    CHECK_EQ(result.verdict, Verdict::Accepted);
    CHECK(result.reading.has_value());
    const auto& r = *result.reading;
    CHECK_EQ(r.raw.source, item.source);
    CHECK_EQ(r.raw.seq, item.seq);
    CHECK_EQ(r.raw.captured, item.captured);
    CHECK_EQ(r.raw.value, item.value);
    CHECK_EQ(r.raw.healthy, item.healthy);
    CHECK_EQ(r.age, age);
    if (item.source != Source::Range)
    {
        CHECK(!r.near);
    }
    return r;
}

void signal_reject(Processor& processor, Sample item, Us now, Verdict reason)
{
    const auto result = processor.process(item, now);
    CHECK_EQ(result.verdict, reason);
    CHECK(!result.reading.has_value());
}

TEST_CASE(signal_bad_source_before_other_checks)
{
    Processor p;
    for (unsigned v : { 3u, 4u, 127u, 255u })
    {
        const auto invalid = static_cast<Source>(v);
        signal_reject(p, { invalid, 1, 1, 100 }, 1, Verdict::BadSource);
        signal_reject(p, { invalid, 2, -1, -1, false }, -1, Verdict::BadSource);
    }
}

TEST_CASE(signal_value_limits_and_health)
{
    struct Bounds
    {
        Source id;
        int lo;
        int hi;
    };
    const Bounds bounds[]{ { Source::Gyro, -2'000'000, 2'000'000 },
                           { Source::Wheel, -6000, 6000 },
                           { Source::Range, 20, 30000 } };
    Processor p;
    for (const auto& b : bounds)
    {
        signal_accept(p, { b.id, 1, 0, b.lo });
        for (int value : { b.lo - 1, b.hi + 1, std::numeric_limits<int>::min(),
                           std::numeric_limits<int>::max() })
        {
            signal_reject(p, { b.id, 2, 1, value }, 1, Verdict::BadValue);
        }
        signal_reject(p, { b.id, 2, 1, b.hi, false }, 0, Verdict::BadValue);
        signal_accept(p, { b.id, 2, 1, b.hi });
    }
}

TEST_CASE(signal_negative_future_and_extreme_times)
{
    Processor p;
    const auto lo = std::numeric_limits<Us>::min();
    const auto hi = std::numeric_limits<Us>::max();
    signal_reject(p, { Source::Wheel, 3, lo, 0 }, hi, Verdict::BadValue);
    signal_reject(p, { Source::Wheel, 3, hi, 0 }, lo, Verdict::BadValue);
    signal_reject(p, { Source::Wheel, 3, hi, 0 }, hi - 1, Verdict::Future);
    signal_reject(p, { Source::Wheel, 3, 0, 0 }, hi, Verdict::Stale);
    signal_accept(p, { Source::Wheel, 3, hi - 1, 0 }, 1);
}

TEST_CASE(signal_ttl_inclusive_and_before_duplicate)
{
    struct Limit
    {
        Source id;
        Us ttl;
    };
    const Limit limits[]{ { Source::Gyro, 10000 },
                          { Source::Wheel, 30000 },
                          { Source::Range, 100000 } };
    Processor p;
    for (const auto& limit : limits)
    {
        const Sample item{ limit.id, 1, 100, 800 };
        signal_accept(p, item, limit.ttl);
        signal_reject(p, item, 100 + limit.ttl + 1, Verdict::Stale);
        signal_reject(p, { limit.id, 2, 110, 800 }, 111 + limit.ttl,
                      Verdict::Stale);
        signal_accept(p, { limit.id, 2, 120, 800 }, limit.ttl);
    }
}

TEST_CASE(signal_first_sample_age_and_raw_copy)
{
    Processor p;
    Sample item{ Source::Wheel, 700, 320, -55 };
    const auto r = p.process(item, 333);
    item.value = 990;
    CHECK(r.reading.has_value());
    CHECK_EQ(r.verdict, Verdict::Accepted);
    CHECK_EQ(r.reading->missing, 0u);
    CHECK_EQ(r.reading->raw.value, -55);
    CHECK_EQ(r.reading->filtered, -55);
    CHECK_EQ(r.reading->age, 13);
    CHECK(!r.reading->near);
}

TEST_CASE(signal_duplicate_precedence_and_retry)
{
    Processor p;
    signal_accept(p, { Source::Gyro, 9, 50, 350 });
    signal_reject(p, { Source::Gyro, 9, 50, 800 }, 60, Verdict::Duplicate);
    signal_reject(p, { Source::Gyro, 9, 70, 800 }, 70, Verdict::Duplicate);
    signal_reject(p, { Source::Gyro, 9, 90, 800 }, 80, Verdict::Future);
    CHECK_EQ(signal_accept(p, { Source::Gyro, 10, 60, 0 }, 20).missing, 0u);
}

TEST_CASE(signal_serial_half_range_and_older_ids)
{
    Processor p;
    constexpr Seq half = Seq{ 1 } << 31;
    signal_accept(p, { Source::Wheel, 17, 5, 600 });
    signal_reject(p, { Source::Wheel, 17 + half, 6, 600 }, 6,
                  Verdict::Reordered);
    signal_reject(p, { Source::Wheel, 18 + half, 7, 600 }, 7,
                  Verdict::Reordered);
    signal_reject(p, { Source::Wheel, 16, 4, 600 }, 8, Verdict::Reordered);
    CHECK_EQ(signal_accept(p, { Source::Wheel, 16 + half, 9, 600 }).missing,
             half - 2);
}

TEST_CASE(signal_wrap_and_missing_across_zero)
{
    constexpr Seq top = std::numeric_limits<Seq>::max();
    Processor p;
    signal_accept(p, { Source::Gyro, top - 1, 1, 30 });
    signal_accept(p, { Source::Gyro, top, 2, 10 });

    const auto wrapped = signal_accept(p, { Source::Gyro, 0, 3, 20 });
    CHECK_EQ(wrapped.missing, 0u);
    signal_reject(p, { Source::Gyro, top, 4, 88 }, 4, Verdict::Reordered);
    signal_accept(p, { Source::Wheel, top - 2, 1, 1 });
    CHECK_EQ(signal_accept(p, { Source::Wheel, 2, 2, 1 }).missing, 4u);
}

TEST_CASE(signal_timestamp_must_advance_with_sequence)
{
    Processor p;
    signal_accept(p, { Source::Gyro, 11, 60, -20 });
    signal_reject(p, { Source::Gyro, 12, 59, 200 }, 70,
                  Verdict::ClockRegression);
    signal_reject(p, { Source::Gyro, 12, 60, 200 }, 70,
                  Verdict::ClockRegression);
    signal_accept(p, { Source::Gyro, 12, 61, 50 }, 10);
    CHECK_EQ(signal_accept(p, { Source::Gyro, 13, 62, -10 }, 11).filtered, -10);
}

TEST_CASE(signal_warmup_and_negative_median)
{
    Processor p;
    CHECK_EQ(signal_accept(p, { Source::Wheel, 1, 1, -300 }).filtered, -300);
    CHECK_EQ(signal_accept(p, { Source::Wheel, 2, 2, -100 }).filtered, -100);
    CHECK_EQ(signal_accept(p, { Source::Wheel, 3, 3, -500 }).filtered, -300);
}

TEST_CASE(signal_sliding_window_preserves_order)
{
    Processor p;
    const int data[]{ 3, 1, 9, 9, 0, 7, 2, 8, 8, 4 };
    const int expected[]{ 3, 1, 3, 9, 9, 7, 2, 7, 8, 8 };
    for (Seq i = 0; i < 10; ++i)
    {
        CHECK_EQ(signal_accept(p, { Source::Gyro, i, i, data[i] }).filtered,
                 expected[i]);
    }
}

TEST_CASE(signal_missing_resets_only_affected_window)
{
    Processor p;
    for (Seq i : { 1u, 2u })
    {
        signal_accept(p, { Source::Gyro, i, i, static_cast<int>(i) });
        signal_accept(p, { Source::Wheel, i, i, static_cast<int>(i) });
    }

    auto gap = signal_accept(p, { Source::Gyro, 7, 3, 990 });
    CHECK_EQ(gap.missing, 4u);
    CHECK_EQ(gap.filtered, 990);
    CHECK_EQ(signal_accept(p, { Source::Gyro, 8, 4, 900 }).filtered, 900);
    CHECK_EQ(signal_accept(p, { Source::Gyro, 9, 5, 800 }).filtered, 900);
    CHECK_EQ(signal_accept(p, { Source::Wheel, 3, 6, 990 }).filtered, 2);
}

TEST_CASE(signal_capture_gap_strictly_over_ttl)
{
    Processor p;
    signal_accept(p, { Source::Gyro, 0, 0, 1 });
    signal_accept(p, { Source::Gyro, 1, 10000, 2 });
    CHECK_EQ(signal_accept(p, { Source::Gyro, 2, 20000, 3 }).filtered, 2);
    auto after = signal_accept(p, { Source::Gyro, 3, 30001, 4 });
    CHECK_EQ(after.filtered, 4);
    CHECK_EQ(after.missing, 0u);
    CHECK_EQ(signal_accept(p, { Source::Gyro, 4, 30002, 5 }).filtered, 5);
}

TEST_CASE(signal_interleaving_and_processor_isolation)
{
    Processor p, q;
    for (Seq i = 1; i <= 3; ++i)
    {
        int a = static_cast<int>(i) * 100;
        const auto first = signal_accept(p, { Source::Gyro, i, 100 + i, a });
        const auto second = signal_accept(p, { Source::Wheel, i, i, -a }, 120);
        const auto third =
            signal_accept(p, { Source::Range, i, 10 + i, 350 }, 120);
        const auto other = signal_accept(q, { Source::Range, i, 10 + i, 1000 });
        CHECK_EQ(first.filtered, i < 3 ? a : 200);
        CHECK_EQ(second.filtered, i < 3 ? -a : -200);
        CHECK(third.near && !other.near);
    }
}

TEST_CASE(signal_near_uses_raw_even_when_median_far)
{
    Processor p;
    CHECK(!signal_accept(p, { Source::Range, 1, 1, 351 }).near);
    CHECK(!signal_accept(p, { Source::Range, 2, 2, 2000 }).near);

    const auto hazard = signal_accept(p, { Source::Range, 3, 3, 350 });
    CHECK_EQ(hazard.filtered, 351);
    CHECK(hazard.near);
}

TEST_CASE(signal_hysteresis_resets_clear_count)
{
    Processor p;
    const int values[]{ 350, 450, 900, 449, 450, 450,
                        350, 450, 450, 450, 351, 350 };
    const bool expected[]{ true, true, true, true,  true,  true,
                           true, true, true, false, false, true };
    for (Seq i = 0; i < 12; ++i)
    {
        CHECK_EQ(signal_accept(p, { Source::Range, i, i, values[i] }).near,
                 expected[i]);
    }
}

TEST_CASE(signal_rejection_preserves_clear_streak_and_window)
{
    Processor p;
    signal_accept(p, { Source::Range, 1, 1, 200 });
    signal_accept(p, { Source::Range, 2, 2, 500 });
    signal_reject(p, { Source::Range, 3, 3, 80, false }, 3, Verdict::BadValue);
    signal_reject(p, { Source::Range, 2, 2, 900 }, 3, Verdict::Duplicate);
    signal_reject(p, { Source::Range, 1, 3, 400 }, 3, Verdict::Reordered);
    signal_reject(p, { Source::Range, 3, 2, 900 }, 3, Verdict::ClockRegression);
    const auto third = signal_accept(p, { Source::Range, 3, 3, 800 });
    CHECK_EQ(third.filtered, 500);
    CHECK(third.near);
    CHECK(!signal_accept(p, { Source::Range, 4, 4, 450 }).near);
}

TEST_CASE(signal_sequence_gap_keeps_latch_restarts_clear_count)
{
    Processor p;
    signal_accept(p, { Source::Range, 0, 0, 300 });
    signal_accept(p, { Source::Range, 1, 1, 450 });
    signal_accept(p, { Source::Range, 2, 2, 450 });
    CHECK(signal_accept(p, { Source::Range, 4, 4, 450 }).near);
    CHECK(signal_accept(p, { Source::Range, 5, 5, 450 }).near);
    CHECK(!signal_accept(p, { Source::Range, 6, 6, 450 }).near);
}

TEST_CASE(signal_time_gap_keeps_latch_restarts_clear_count)
{
    Processor p;
    signal_accept(p, { Source::Range, 0, 0, 300 });
    signal_accept(p, { Source::Range, 1, 1, 450 });
    signal_accept(p, { Source::Range, 2, 100001, 450 });
    CHECK(signal_accept(p, { Source::Range, 3, 200002, 450 }).near);
    CHECK(signal_accept(p, { Source::Range, 4, 200003, 450 }).near);
    CHECK(!signal_accept(p, { Source::Range, 5, 300003, 450 }).near);
}

TEST_CASE(signal_stream_over_many_sequence_wrap_slots)
{
    Processor p;
    std::array<int, 3> recent{};
    for (Seq i = 0; i < 1024; ++i)
    {
        const int value = static_cast<int>((i * 7919u) % 11999u) - 5999;
        recent[i % 3] = value;
        auto sorted = recent;
        std::sort(sorted.begin(), sorted.end());
        const auto r = signal_accept(
            p, { Source::Wheel, Seq{ 0xffffff00u } + i, 5 * i, value });
        CHECK_EQ(r.filtered, i < 2 ? value : sorted[1]);
        CHECK_EQ(r.missing, 0u);
    }
}

// Step 3 | Atomic counters and peak age
Result meter_reading(Us age, Seq missing, bool near)
{
    const int value = near ? 250 : 900;
    return { Verdict::Accepted,
             Reading{
                 { Source::Range, 10, 0, value }, age, value, missing, near } };
}

template <typename Work>
void meter_team(Work work)
{
    Errors e;
    std::array<std::thread, 4> team;
    std::mutex gate;
    std::unique_lock<std::mutex> start(gate);
    e.capture([&] {
        for (unsigned id = 0; id < team.size(); ++id)
        {
            team[id] = std::thread([&, id] {
                e.capture([&] {
                    {
                        std::lock_guard<std::mutex> ready(gate);
                    }
                    work(id);
                });
            });
        }
    });
    start.unlock();
    for (auto& t : team)
    {
        if (t.joinable())
        {
            t.join();
        }
    }
    e.rethrow();
}

TEST_CASE(meter_initial_snapshot_and_independent_instances)
{
    Meters a, b;
    const auto before = a.snapshot();
    a.pushed(Status::Ok);
    a.processed(meter_reading(19, 3, true));
    for (const auto& t : { before, b.snapshot() })
    {
        for (auto n : t.pushes)
        {
            CHECK_EQ(n, 0u);
        }
        for (auto n : t.results)
        {
            CHECK_EQ(n, 0u);
        }
        CHECK_EQ(t.missing, 0u);
        CHECK_EQ(t.near_samples, 0u);
        CHECK_EQ(t.max_age, 0);
    }
    const auto first = a.snapshot();
    const auto again = a.snapshot();
    CHECK_EQ(first.pushes[0], 1u);
    CHECK_EQ(again.pushes[0], 1u);
    CHECK_EQ(again.results[0], 1u);
    CHECK_EQ(again.max_age, 19);
}

TEST_CASE(meter_all_push_statuses_count_once)
{
    Meters m;
    const Status codes[]{ Status::Ok,      Status::Replaced, Status::Full,
                          Status::Timeout, Status::Closed,   Status::Aborted };
    for (unsigned i = 0; i < 6; ++i)
    {
        for (unsigned n = 0; n <= i; ++n)
        {
            m.pushed(codes[i]);
        }
    }

    const auto t = m.snapshot();
    for (unsigned i = 0; i < 6; ++i)
    {
        CHECK_EQ(t.pushes[i], i + 1u);
    }
    for (auto n : t.results)
    {
        CHECK_EQ(n, 0u);
    }
}

TEST_CASE(meter_verdict_buckets_and_empty_rejections)
{
    Meters m;
    const Verdict codes[]{ Verdict::BadSource,      Verdict::BadValue,
                           Verdict::Future,         Verdict::Stale,
                           Verdict::Duplicate,      Verdict::Reordered,
                           Verdict::ClockRegression };
    for (unsigned i = 0; i < 7; ++i)
    {
        for (unsigned n = 0; n <= i; ++n)
        {
            m.processed({ codes[i], std::nullopt });
        }
    }

    const auto t = m.snapshot();
    CHECK_EQ(t.results[0], 0u);
    for (unsigned i = 1; i < 8; ++i)
    {
        CHECK_EQ(t.results[i], i);
    }
    for (auto n : t.pushes)
    {
        CHECK_EQ(n, 0u);
    }
    CHECK_EQ(t.max_age, 0);
    CHECK_EQ(t.near_samples, 0u);
    CHECK_EQ(t.missing, 0u);
}

TEST_CASE(meter_missing_uses_64_bits_and_near_counts_samples)
{
    Meters m;
    constexpr Seq gap = (Seq{ 1 } << 31) - 2u;
    m.processed(meter_reading(1, gap, true));
    m.processed(meter_reading(1, gap, true));
    m.processed(meter_reading(1, gap, false));
    m.processed(meter_reading(1, 0, true));

    const auto t = m.snapshot();
    CHECK_EQ(t.results[0], 4u);
    CHECK_EQ(t.near_samples, 3u);
    CHECK_EQ(t.missing, Count{ 3 } * gap);
}

TEST_CASE(meter_peak_survives_smaller_and_equal_ages)
{
    Meters m;
    for (Us age : { 0, 21, 10, 99, 99, 0, 98 })
    {
        m.processed(meter_reading(age, 0, false));
    }

    const auto t = m.snapshot();
    CHECK_EQ(t.max_age, 99);
    CHECK_EQ(t.results[0], 7u);
    CHECK_EQ(t.near_samples, 0u);
}

TEST_CASE(meter_concurrent_pushes_share_counters)
{
    Meters m;
    meter_team([&](unsigned id) {
        for (unsigned i = 0; i < 6000; ++i)
        {
            m.pushed(Status::Ok);
            m.pushed(static_cast<Status>((id + i) % 6));
        }
    });

    const auto t = m.snapshot();
    CHECK_EQ(t.pushes[0], 28000u);
    for (unsigned i = 1; i < 6; ++i)
    {
        CHECK_EQ(t.pushes[i], 4000u);
    }
}

TEST_CASE(meter_concurrent_peak_and_accepted_totals)
{
    Meters m;
    meter_team([&](unsigned id) {
        for (unsigned i = 0; i < 8000; ++i)
        {
            m.processed(meter_reading(4 * i + id, id, i % 2 == 0));
            m.processed({ Verdict::Future, std::nullopt });
        }
        m.processed(meter_reading(0, 0, false));
    });

    const auto t = m.snapshot();
    CHECK_EQ(t.max_age, 31999);
    CHECK_EQ(t.results[0], 32004u);
    CHECK_EQ(t.results[static_cast<std::size_t>(Verdict::Future)], 32000u);
    CHECK_EQ(t.missing, 48000u);
    CHECK_EQ(t.near_samples, 16000u);
}

TEST_CASE(meter_live_snapshot_is_monotone_per_field)
{
    Meters m;
    meter_team([&](unsigned id) {
        if (id != 0)
        {
            for (unsigned i = 1; i <= 4000; ++i)
            {
                m.pushed(Status::Ok);
                m.processed(meter_reading(i, 1, true));
            }
            return;
        }
        // Each field can reflect a different instant.
        Totals prev;
        for (unsigned i = 0; i < 4000; ++i)
        {
            const auto t = m.snapshot();
            CHECK(prev.pushes[0] <= t.pushes[0] && t.pushes[0] <= 12000u);
            CHECK(prev.results[0] <= t.results[0] && t.results[0] <= 12000u);
            CHECK(prev.missing <= t.missing && t.missing <= 12000u);
            CHECK(prev.near_samples <= t.near_samples &&
                  t.near_samples <= 12000u);
            CHECK(prev.max_age <= t.max_age && t.max_age <= 4000);
            prev = t;
        }
    });

    const auto t = m.snapshot();
    CHECK_EQ(t.pushes[0], 12000u);
    CHECK_EQ(t.results[0], 12000u);
    CHECK_EQ(t.missing, 12000u);
    CHECK_EQ(t.near_samples, 12000u);
    CHECK_EQ(t.max_age, 4000);
}

// Step 4 | Producer and consumer lifetimes
// Use a fixed clock so scheduling cannot change a verdict.
Us pipe_time()
{
    return 5000;
}

void pipe_ignore(const Reading&)
{
}

Feeds pipe_inputs(Seq count = 0)
{
    Feeds inputs;
    for (std::size_t i = 0; i < sources; ++i)
    {
        inputs[i].next = [i, count,
                          n = Seq{ 0 }]() mutable -> std::optional<Sample> {
            if (n == count)
            {
                return std::nullopt;
            }
            ++n;
            return Sample{ static_cast<Source>(i), n, n, 700 };
        };
    }
    return inputs;
}

Count pipe_count(const Report& r, Status s)
{
    return r.totals.pushes[static_cast<std::size_t>(s)];
}

Count pipe_results(const Report& r, Verdict v)
{
    return r.totals.results[static_cast<std::size_t>(v)];
}

void pipe_balance(const Report& r, State state = State::Draining)
{
    queue_verify_balance(r.queue);
    CHECK_EQ(r.queue.state, state);
    CHECK_EQ(r.queue.waiting_push, 0u);
    CHECK_EQ(r.queue.waiting_pop, 0u);
    CHECK_EQ(r.queue.size, 0u);
    CHECK_EQ(r.queue.inserted,
             pipe_count(r, Status::Ok) + pipe_count(r, Status::Replaced));
    CHECK_EQ(r.queue.evicted, pipe_count(r, Status::Replaced));
    CHECK_EQ(r.queue.popped,
             std::accumulate(r.totals.results.begin(), r.totals.results.end(),
                             Count{ 0 }));
}

TEST_CASE(pipeline_empty_inputs_close_after_last_producer)
{
    Pipeline p;
    std::atomic<int> calls{ 0 };
    auto feeds = pipe_inputs();
    for (auto& feed : feeds)
    {
        feed.next = [&] {
            ++calls;
            return std::nullopt;
        };
    }

    const auto r = p.run(
        feeds, []() -> Us { throw std::runtime_error("unexpected now"); },
        [](const Reading&) { CHECK(false); });
    CHECK_EQ(calls.load(), 3);
    CHECK_EQ(r.queue.inserted, 0u);
    CHECK(!p.cancelled());

    pipe_balance(r);
}

TEST_CASE(pipeline_uses_four_distinct_worker_threads)
{
    Pipeline p;
    auto feeds = pipe_inputs();

    const auto caller = std::this_thread::get_id();
    std::array<std::thread::id, 4> ids{};
    std::atomic<int> ready{ 0 };
    std::atomic<bool> reading{ false };
    for (std::size_t i = 0; i < sources; ++i)
    {
        feeds[i].next = [&, i,
                         sent = false]() mutable -> std::optional<Sample> {
            if (sent)
            {
                CHECK(await_condition([&] { return reading.load(); }));
                return std::nullopt;
            }
            ids[i] = std::this_thread::get_id();
            ++ready;
            CHECK(await_condition([&] { return ready.load() == 3; }));
            sent = true;
            return Sample{ static_cast<Source>(i), 1, 1, 600 };
        };
    }
    std::thread::id timing{};

    const auto r = p.run(
        feeds,
        [&] {
            timing = std::this_thread::get_id();
            return pipe_time();
        },
        [&](const Reading&) {
            const auto id = std::this_thread::get_id();
            CHECK_EQ(id, timing);
            if (!reading.exchange(true))
            {
                ids[3] = id;
            }
            CHECK_EQ(ids[3], id);
        });

    pipe_balance(r);
    CHECK_EQ(r.queue.popped, 3u);
    for (std::size_t i = 0; i < ids.size(); ++i)
    {
        CHECK(ids[i] != caller && ids[i] != std::thread::id{});
        for (std::size_t j = 0; j < i; ++j)
        {
            CHECK(ids[i] != ids[j]);
        }
    }
}

TEST_CASE(pipeline_wait_preserves_each_stream_under_load)
{
    Pipeline p;
    constexpr Seq jobs = 4000;
    std::array<Seq, sources> last{};

    const auto r = p.run(pipe_inputs(jobs), pipe_time, [&](const Reading& v) {
        const auto index = static_cast<std::size_t>(v.raw.source);
        CHECK(index < sources);
        ++last[index];
        CHECK_EQ(v.raw.seq, last[index]);
        CHECK_EQ(v.filtered, 700);
        CHECK_EQ(v.age, pipe_time() - v.raw.captured);
        CHECK_EQ(v.missing, 0u);
    });

    pipe_balance(r);
    CHECK_EQ(r.queue.inserted, jobs * sources);
    CHECK_EQ(pipe_results(r, Verdict::Accepted), jobs * sources);
    for (auto n : last)
    {
        CHECK_EQ(n, jobs);
    }
    CHECK_EQ(r.totals.max_age, 4999);
    CHECK_EQ(p.totals().missing, 0u);
    CHECK_EQ(p.inventory().popped, r.queue.popped);
}

TEST_CASE(pipeline_clock_at_consumption_and_only_accepted_reach_sink)
{
    Pipeline p;
    auto feeds = pipe_inputs();
    const std::vector<Sample> samples{
        { Source::Gyro, 1, 0, 5 },     { Source::Gyro, 2, 10, 2 },
        { Source::Gyro, 2, 11, 5 },    { Source::Gyro, 4, 13, 2 },
        { Source::Gyro, 5, 30000, 2 }, { Source::Gyro, 6, 15, 0, false }
    };
    feeds[0].next = [&,
                     i = std::size_t{ 0 }]() mutable -> std::optional<Sample> {
        if (i == samples.size())
        {
            return std::nullopt;
        }
        return samples[i++];
    };
    std::vector<Reading> actual;
    Count calls = 0;

    const auto r = p.run(
        feeds,
        [&] {
            ++calls;
            CHECK_EQ(p.inventory().popped, calls);
            return Us{ 10000 } + static_cast<Us>(calls);
        },
        [&](const Reading& v) {
            actual.push_back(v);
            CHECK_EQ(p.totals().results[0], actual.size());
        });

    pipe_balance(r);
    CHECK_EQ(calls, samples.size());
    CHECK_EQ(actual.size(), 2u);
    CHECK_EQ(actual[0].raw.seq, 2u);
    CHECK_EQ(actual[0].age, 9992);
    CHECK_EQ(actual[1].raw.seq, 4u);
    CHECK_EQ(r.totals.missing, 1u);
    for (auto v : { Verdict::Stale, Verdict::Duplicate, Verdict::Future,
                    Verdict::BadValue })
    {
        CHECK_EQ(pipe_results(r, v), 1u);
    }
}

TEST_CASE(pipeline_surviving_feed_retains_filter_and_near_state)
{
    Pipeline p;
    auto feeds = pipe_inputs();
    const std::array<int, 6> distances{ 800, 900, 200, 500, 600, 700 };
    feeds[2].next = [&, n = Seq{ 0 }]() mutable -> std::optional<Sample> {
        if (n == distances.size())
        {
            return std::nullopt;
        }
        ++n;
        return Sample{ Source::Range, n, n, distances[n - 1] };
    };
    std::vector<Reading> rows;

    const auto r =
        p.run(feeds, pipe_time, [&](const Reading& x) { rows.push_back(x); });
    pipe_balance(r);
    CHECK_EQ(rows.size(), 6u);
    CHECK_EQ(rows[2].filtered, 800);
    CHECK(rows[2].near && rows[4].near && !rows[5].near);
    CHECK_EQ(r.totals.near_samples, 3u);
}

// Pause after the first pop so exactly seven pushes hit a full queue.
void pipe_overload(Policy policy, Us wait, Status expected)
{
    Pipeline p;
    auto feeds = pipe_inputs();
    std::atomic<bool> started{ false };
    std::atomic<bool> finished{ false };
    constexpr Seq extra = 7;
    feeds[0].policy = policy;
    feeds[0].wait_us = wait;
    feeds[0].next = [&, n = Seq{ 0 }]() mutable -> std::optional<Sample> {
        if (n == 1)
        {
            CHECK(await_condition([&] { return started.load(); }));
        }
        if (n == 1 + Inbox::capacity + extra)
        {
            finished.store(true);
            return std::nullopt;
        }
        ++n;
        return Sample{ Source::Gyro, n, n, 50 };
    };
    std::vector<Seq> seen;

    const auto r = p.run(feeds, pipe_time, [&](const Reading& v) {
        seen.push_back(v.raw.seq);
        if (seen.size() == 1)
        {
            started.store(true);
            CHECK(await_condition([&] { return finished.load(); }));
        }
    });

    pipe_balance(r);
    CHECK_EQ(r.queue.peak, Inbox::capacity);
    CHECK_EQ(pipe_count(r, expected), extra);
    CHECK_EQ(pipe_count(r, Status::Ok), 1u + Inbox::capacity);
    CHECK_EQ(seen.size(), 1u + Inbox::capacity);
    CHECK_EQ(seen.front(), 1u);
    const Seq skipped = expected == Status::Replaced ? extra : 0;
    for (std::size_t i = 1; i < seen.size(); ++i)
    {
        CHECK_EQ(seen[i], 1 + skipped + i);
    }
    CHECK_EQ(r.totals.missing, skipped);
}

TEST_CASE(pipeline_overload_reject_drops_new_items)
{
    pipe_overload(Policy::Reject, -1, Status::Full);
}

TEST_CASE(pipeline_overload_replace_does_not_hide_gap)
{
    pipe_overload(Policy::ReplaceOldest, -1, Status::Replaced);
}

TEST_CASE(pipeline_overload_finite_wait_counts_timeout)
{
    pipe_overload(Policy::Wait, 500, Status::Timeout);
}

TEST_CASE(pipeline_cancel_before_run_skips_all_callbacks)
{
    Pipeline p;
    CHECK(!p.cancelled());
    p.cancel();
    p.cancel();
    CHECK(p.cancelled());
    auto feeds = pipe_inputs();
    for (auto& f : feeds)
    {
        f.next = []() -> std::optional<Sample> {
            throw std::runtime_error("next");
        };
    }

    const auto r = p.run(feeds, pipe_time, pipe_ignore);
    pipe_balance(r, State::Aborted);
    CHECK_EQ(r.queue.inserted, 0u);
}

// A woken writer can still count as waiting after a pop frees a slot.
bool pipe_all_writers_blocked(const Pipeline& p)
{
    const auto q = p.inventory();
    return q.size == Inbox::capacity && q.waiting_push == sources;
}

TEST_CASE(pipeline_sink_cancel_unblocks_three_full_writers)
{
    Pipeline p;
    unsigned sinks = 0;

    const auto r = p.run(pipe_inputs(1000), pipe_time, [&](const Reading&) {
        ++sinks;
        CHECK(await_condition([&] { return pipe_all_writers_blocked(p); }));
        p.cancel();
        CHECK(p.cancelled());
    });

    pipe_balance(r, State::Aborted);
    CHECK_EQ(sinks, 1u);
    CHECK_EQ(r.queue.discarded, Inbox::capacity);
    CHECK_EQ(pipe_count(r, Status::Aborted), sources);
    CHECK_EQ(pipe_results(r, Verdict::Accepted), 1u);
}

TEST_CASE(pipeline_external_cancel_wakes_empty_consumer)
{
    Pipeline p;
    auto feeds = pipe_inputs();
    std::atomic<int> entered{ 0 };
    for (auto& f : feeds)
    {
        f.next = [&]() -> std::optional<Sample> {
            ++entered;
            CHECK(await_condition([&] { return p.cancelled(); }));
            return Sample{};
        };
    }
    Errors errors;
    Report r;
    std::atomic<bool> done{ false };
    std::thread background([&] {
        errors.capture([&] { r = p.run(feeds, pipe_time, pipe_ignore); });
        done.store(true);
    });
    bool waiting = false;
    errors.capture([&] {
        waiting = await_condition([&] {
                      return done.load() || (entered.load() == 3 &&
                                             p.inventory().waiting_pop == 1);
                  }) &&
                  !done.load();
        p.cancel();
    });
    background.join();
    errors.rethrow();
    CHECK(waiting);

    pipe_balance(r, State::Aborted);
    CHECK_EQ(r.queue.inserted, 0u);
    CHECK_EQ(std::accumulate(r.totals.pushes.begin(), r.totals.pushes.end(),
                             Count{ 0 }),
             0u);
}

struct PipeError
{
    int origin;
};

void pipe_failure(int origin)
{
    Pipeline p;
    auto feeds = pipe_inputs(1000);
    if (origin == 1)
    {
        feeds[0].next = []() -> std::optional<Sample> { throw PipeError{ 1 }; };
    }
    bool caught = false;
    try
    {
        p.run(
            feeds,
            [&] {
                if (origin == 2)
                {
                    throw PipeError{ 2 };
                }
                return pipe_time();
            },
            [&](const Reading&) {
                if (origin == 3)
                {
                    CHECK(await_condition(
                        [&] { return pipe_all_writers_blocked(p); }));
                    throw PipeError{ 3 };
                }
            });
    }
    catch (const PipeError& error)
    {
        CHECK_EQ(error.origin, origin);
        caught = true;
    }
    CHECK(caught && p.cancelled());
    const auto q = p.inventory();
    queue_verify_balance(q);
    CHECK_EQ(q.state, State::Aborted);
    CHECK_EQ(q.size + q.waiting_pop + q.waiting_push, 0u);
    if (origin == 3)
    {
        CHECK_EQ(q.discarded, Inbox::capacity);
    }
}

TEST_CASE(pipeline_producer_exception_rethrown)
{
    pipe_failure(1);
}

TEST_CASE(pipeline_clock_exception_rethrown)
{
    pipe_failure(2);
}

TEST_CASE(pipeline_sink_exception_aborts_blocked_producers)
{
    pipe_failure(3);
}

TEST_CASE(pipeline_validates_before_consuming_single_use)
{
    Pipeline p;

    for (int invalid = 0; invalid < 5; ++invalid)
    {
        auto inputs = pipe_inputs();
        ReadClock now = pipe_time;
        Sink sink = pipe_ignore;

        if (invalid == 0)
        {
            now = {};
        }
        if (invalid == 1)
        {
            sink = {};
        }
        if (invalid == 2)
        {
            inputs[2].next = {};
        }
        if (invalid == 3)
        {
            inputs[0].wait_us = -2;
        }
        if (invalid == 4)
        {
            inputs[1].wait_us = 1'000'001;
        }

        bool caught = false;
        try
        {
            p.run(inputs, now, sink);
        }
        catch (const std::invalid_argument&)
        {
            caught = true;
        }
        CHECK(caught);
        CHECK_EQ(p.inventory().state, State::Open);
    }

    auto inputs = pipe_inputs(1);
    inputs[0].wait_us = 0;
    inputs[1].wait_us = 1'000'000;

    const auto r = p.run(inputs, pipe_time, pipe_ignore);
    pipe_balance(r);
    CHECK_EQ(r.queue.popped, 3u);
}

TEST_CASE(pipeline_rejects_second_run_while_active_and_after_join)
{
    Pipeline p;
    auto again = [&] {
        bool caught = false;
        try
        {
            p.run(pipe_inputs(), pipe_time, pipe_ignore);
        }
        catch (const std::logic_error&)
        {
            caught = true;
        }
        CHECK(caught);
    };

    const auto r =
        p.run(pipe_inputs(1), pipe_time, [&](const Reading&) { again(); });
    pipe_balance(r);
    CHECK_EQ(r.queue.popped, 3u);
    again();
    CHECK(!p.cancelled());
}

#if defined(PULSE_ADVANCED)

// Step 5 | Synchronization by capture time
Sample sync_item(Source source, Us stamp, Seq seq = 0)
{
    return { source, seq, stamp, 550, true };
}

TEST_CASE(sync_rejects_invalid_before_late)
{
    Synchronizer s;
    CHECK(!s.next(0));
    CHECK(!s.add(sync_item(static_cast<Source>(255), 0)));
    CHECK(!s.add(sync_item(Source::Range, -1)));
    CHECK_EQ(s.stats().invalid, 2u);
    CHECK_EQ(s.stats().late, 0u);
    CHECK_EQ(s.stats().pending, 0u);
}

TEST_CASE(sync_capacity_is_per_source_and_duplicate_precedes_full)
{
    Synchronizer s;
    for (Us t = 8; t > 0; --t)
    {
        CHECK(s.add(sync_item(Source::Wheel, t)));
    }
    CHECK(!s.add(sync_item(Source::Wheel, 4, 99)));
    CHECK(!s.add(sync_item(Source::Wheel, 0)));
    CHECK(s.add(sync_item(Source::Range, 1)));
    CHECK(s.add(sync_item(Source::Gyro, 1)));
    CHECK_EQ(s.stats().pending, 10u);
    CHECK_EQ(s.stats().duplicate, 1u);
    CHECK_EQ(s.stats().full, 1u);
    const auto b = s.next(1);
    CHECK(b);
    CHECK_EQ(b->items[1].captured, 1);
    CHECK(s.add(sync_item(Source::Wheel, 9)));
    CHECK_EQ(s.stats().pending, 8u);
}

TEST_CASE(sync_same_stamp_different_sources_and_value_copy)
{
    Synchronizer s;
    auto sample = sync_item(Source::Range, 0, 75);
    CHECK(s.add(sample));
    sample.value = 999;
    CHECK(s.add(sync_item(Source::Wheel, 0, 5)));
    CHECK(s.add(sync_item(Source::Gyro, 0, 7)));
    const auto b = s.next(0);
    CHECK(b);
    CHECK_EQ(b->items[0].source, Source::Gyro);
    CHECK_EQ(b->items[1].source, Source::Wheel);
    CHECK_EQ(b->items[2].source, Source::Range);
    CHECK_EQ(b->items[2].seq, 75u);
    CHECK_EQ(b->items[2].value, 550);
    CHECK(b->items[2].healthy);
    CHECK_EQ(b->skew, 0);
    CHECK_EQ(s.stats().matched, 1u);
    CHECK_EQ(s.stats().pending, 0u);
}

TEST_CASE(sync_sorted_heads_not_nearest_neighbors)
{
    Synchronizer s;
    CHECK(s.add(sync_item(Source::Gyro, 3099)));
    CHECK(s.add(sync_item(Source::Wheel, 3100)));
    CHECK(s.add(sync_item(Source::Gyro, 1200)));
    CHECK(s.add(sync_item(Source::Range, 3200)));
    const auto b = s.next(3200);
    CHECK(b);
    CHECK_EQ(b->items[0].captured, 1200);
    CHECK_EQ(b->skew, 2000);
    CHECK_EQ(s.stats().pending, 1u);
}

TEST_CASE(sync_one_bundle_per_call_and_equal_watermarks)
{
    Synchronizer s;
    for (auto id : { Source::Range, Source::Gyro, Source::Wheel })
    {
        CHECK(s.add(sync_item(id, 10000)));
        CHECK(s.add(sync_item(id, 9000)));
    }
    const auto first = s.next(10000);
    CHECK(first);
    CHECK_EQ(first->items[0].captured, 9000);
    CHECK_EQ(s.stats().pending, 3u);
    CHECK(!s.add(sync_item(Source::Range, 10000)));
    CHECK(!s.add(sync_item(Source::Gyro, 9999)));
    CHECK_EQ(s.stats().late, 2u);
    CHECK_EQ(s.stats().duplicate, 0u);
    const auto second = s.next(10000);
    CHECK(second);
    CHECK_EQ(second->items[0].captured, 10000);
    CHECK(!s.next(10000));
    CHECK_EQ(s.stats().matched, 2u);
}

TEST_CASE(sync_never_consumes_a_future_head)
{
    Synchronizer s;
    CHECK(s.add(sync_item(Source::Wheel, 2000)));
    CHECK(s.add(sync_item(Source::Gyro, 3100)));
    CHECK(s.add(sync_item(Source::Range, 4000)));
    CHECK(!s.next(1999));
    CHECK(!s.next(3999));
    CHECK_EQ(s.stats().pending, 3u);
    CHECK(s.add(sync_item(Source::Range, 5000)));
    const auto b = s.next(4000);
    CHECK(b);
    CHECK_EQ(b->skew, 2000);
    CHECK_EQ(s.stats().pending, 1u);
}

TEST_CASE(sync_tolerance_is_inclusive_even_at_expiration)
{
    Synchronizer s;
    CHECK(s.add(sync_item(Source::Range, 100)));
    CHECK(s.add(sync_item(Source::Wheel, 450)));
    CHECK(!s.next(2599));
    CHECK_EQ(s.stats().unmatched, 0u);
    CHECK(s.add(sync_item(Source::Gyro, 2600)));
    const auto b = s.next(2600);
    CHECK(b);
    CHECK_EQ(b->skew, 2500);
    CHECK_EQ(s.stats().unmatched, 0u);
}

TEST_CASE(sync_missing_stream_expires_only_impossible_heads)
{
    Synchronizer s;
    CHECK(s.add(sync_item(Source::Gyro, 100)));
    CHECK(s.add(sync_item(Source::Wheel, 100)));
    CHECK(s.add(sync_item(Source::Gyro, 101)));
    CHECK(s.add(sync_item(Source::Range, 2601)));
    CHECK(!s.next(2600));
    CHECK_EQ(s.stats().unmatched, 2u);
    CHECK_EQ(s.stats().pending, 2u);
    CHECK(s.add(sync_item(Source::Wheel, 2601)));
    CHECK(s.next(2601));
    CHECK_EQ(s.stats().pending, 0u);
}

TEST_CASE(sync_skips_old_heads_then_matches_in_one_call)
{
    Synchronizer s;
    for (Us t : { 0, 1000, 1001 })
    {
        CHECK(s.add(sync_item(Source::Range, t)));
    }
    CHECK(s.add(sync_item(Source::Gyro, 3501)));
    CHECK(s.add(sync_item(Source::Wheel, 3000)));
    const auto b = s.next(3501);
    CHECK(b);
    CHECK_EQ(b->items[2].captured, 1001);
    CHECK_EQ(s.stats().unmatched, 2u);
    CHECK_EQ(s.stats().pending, 0u);
}

TEST_CASE(sync_bad_watermark_preserves_data_and_frontier)
{
    Synchronizer s;
    CHECK(s.add(sync_item(Source::Range, 57)));
    CHECK(!s.next(80));
    for (Us bad : { Us{ -1 }, Us{ 79 }, std::numeric_limits<Us>::min() })
    {
        bool threw = false;
        try
        {
            (void)s.next(bad);
        }
        catch (const std::invalid_argument&)
        {
            threw = true;
        }
        CHECK(threw);
        CHECK_EQ(s.stats().pending, 1u);
        CHECK_EQ(s.stats().unmatched, 0u);
    }
    CHECK(!s.add(sync_item(Source::Gyro, 80)));
    CHECK_EQ(s.stats().late, 1u);
    CHECK(s.add(sync_item(Source::Gyro, 81)));
    CHECK(s.add(sync_item(Source::Wheel, 81)));
    CHECK(s.next(81));
}

TEST_CASE(sync_maximum_time_flush_preserves_possible_matches)
{
    Synchronizer s;
    const Us hi = std::numeric_limits<Us>::max();
    CHECK(s.add(sync_item(Source::Gyro, 0)));
    CHECK(s.add(sync_item(Source::Gyro, hi - 2)));
    CHECK(s.add(sync_item(Source::Wheel, hi - 1)));
    CHECK(s.add(sync_item(Source::Range, hi)));
    CHECK(s.add(sync_item(Source::Gyro, hi)));
    CHECK(!s.next(hi - 1));
    CHECK_EQ(s.stats().unmatched, 1u);
    const auto b = s.next(hi);
    CHECK(b);
    CHECK_EQ(b->skew, 2);
    CHECK_EQ(s.stats().pending, 1u);
    CHECK(!s.next(hi));
    CHECK_EQ(s.stats().unmatched, 2u);
    CHECK_EQ(s.stats().pending, 0u);
    CHECK(!s.add(sync_item(Source::Wheel, hi)));
}

TEST_CASE(sync_repeated_batches_preserve_conservation)
{
    Synchronizer s;
    Count attempts = 0;
    for (Us base = 0; base < 800000; base += 10000)
    {
        for (auto id : { Source::Gyro, Source::Wheel, Source::Range })
        {
            for (Us t = 7; t >= 0; --t)
            {
                CHECK(s.add(
                    sync_item(id, base + t * 100 + static_cast<int>(id))));
                ++attempts;
            }
        }
        for (Us t = 0; t < 8; ++t)
        {
            const auto b = s.next(base + 800);
            CHECK(b);
            CHECK_EQ(b->items[0].captured, base + t * 100);
            CHECK_EQ(b->skew, 2);
            const auto stat = s.stats();
            CHECK_EQ(attempts,
                     3 * stat.matched + stat.unmatched + stat.pending);
        }
    }
    CHECK_EQ(s.stats().matched, 640u);
    CHECK_EQ(s.stats().pending, 0u);
}

// Step 6 | Publishing the latest reading
void bulletin_check(const Latest& got, const Latest& expected)
{
    CHECK_EQ(got.revision, expected.revision);
    CHECK_EQ(got.source, expected.source);
    CHECK_EQ(got.seq, expected.seq);
    CHECK_EQ(got.captured, expected.captured);
    CHECK_EQ(got.filtered, expected.filtered);
    CHECK_EQ(got.near, expected.near);
}

TEST_CASE(bulletin_empty_preserves_output)
{
    const Bulletin board;
    const Latest sentinel{ 27, Source::Wheel, 51, 800, -43, true };
    Latest out = sentinel;
    for (unsigned attempts : { 0u, 1u, 30u })
    {
        CHECK(!board.try_read(out, attempts));
        bulletin_check(out, sentinel);
    }
}

TEST_CASE(bulletin_zero_budget_even_after_publish)
{
    Bulletin board;
    board.publish(
        Reading{ { Source::Gyro, 7, 303, 91, true }, 8, 35, 0, false });
    const Latest sentinel{ 9, Source::Range, 5, 321, 330, true };
    Latest out = sentinel;
    CHECK(!board.try_read(out, 0));
    bulletin_check(out, sentinel);
    CHECK(board.try_read(out, 1));
    bulletin_check(out, Latest{ 1, Source::Gyro, 7, 303, 35, false });
}

TEST_CASE(bulletin_copies_filtered_fields)
{
    Bulletin board;
    Reading input{ { Source::Range, 50, 1234, 200, true }, 24, 415, 0, true };
    board.publish(input);
    input = {};
    Latest out{};
    CHECK(board.try_read(out, 1));
    bulletin_check(out, Latest{ 1, Source::Range, 50, 1234, 415, true });
}

TEST_CASE(bulletin_latest_only_and_non_consuming)
{
    Bulletin board;
    board.publish(
        Reading{ { Source::Range, 11, 209, 201, true }, 3, 201, 0, true });
    board.publish(
        Reading{ { Source::Wheel, 2, 190, -35, true }, 26, -35, 0, false });
    const Bulletin& reader = board;
    for (unsigned n = 1; n <= 10; ++n)
    {
        Latest out{};
        CHECK(reader.try_read(out, n));
        bulletin_check(out, Latest{ 2, Source::Wheel, 2, 190, -35, false });
    }
}

TEST_CASE(bulletin_revision_independent_of_sequence)
{
    Bulletin board;
    const Seq last = std::numeric_limits<Seq>::max();
    const Us end = std::numeric_limits<Us>::max();
    Reading input{
        { Source::Gyro, last, end - 1, -103, true }, 0, -103, 0, false
    };
    board.publish(input);
    Latest out{};
    CHECK(board.try_read(out, 1));
    bulletin_check(out, Latest{ 1, Source::Gyro, last, end - 1, -103, false });
    input.raw.seq = 0;
    input.raw.captured = end;
    board.publish(input);
    board.publish(input);
    CHECK(board.try_read(out, 1));
    bulletin_check(out, Latest{ 3, Source::Gyro, 0, end, -103, false });
}

TEST_CASE(bulletin_instances_are_independent)
{
    Bulletin first, second;
    first.publish(Reading{ { Source::Gyro, 0, 0, 0, true }, 0, 0, 0, false });
    Latest out{};
    CHECK(!second.try_read(out, 2));
    second.publish(
        Reading{ { Source::Wheel, 44, 91, 21, true }, 0, 21, 0, false });
    CHECK(first.try_read(out, 1));
    bulletin_check(out, Latest{ 1, Source::Gyro, 0, 0, 0, false });
    CHECK(second.try_read(out, 1));
    bulletin_check(out, Latest{ 1, Source::Wheel, 44, 91, 21, false });
}

TEST_CASE(bulletin_shared_readers)
{
    Bulletin board;
    board.publish(
        Reading{ { Source::Range, 8, 104, 71, true }, 9, 71, 0, true });
    Errors e;
    std::array<std::thread, 4> readers;
    e.capture([&] {
        for (auto& thread : readers)
        {
            thread = std::thread([&] {
                e.capture([&] {
                    for (unsigned i = 0; i < 1000; ++i)
                    {
                        Latest out{};
                        CHECK(board.try_read(out, 1));
                        bulletin_check(
                            out, Latest{ 1, Source::Range, 8, 104, 71, true });
                    }
                });
            });
        }
    });
    for (auto& thread : readers)
    {
        if (thread.joinable())
        {
            thread.join();
        }
    }
    e.rethrow();
}

// Derive the fields from the revision to detect torn reads.
Reading bulletin_pattern(Seq revision)
{
    const auto sensor = static_cast<Source>(revision % 3);
    const bool near = sensor == Source::Range && (revision & 1u) != 0;
    const int value = sensor == Source::Range
                          ? (near ? 150 : 700)
                          : static_cast<int>(revision % 6000) - 3000;
    return Reading{ { sensor, revision * 17u, static_cast<Us>(revision) * 51,
                      value, true },
                    0,
                    value,
                    0,
                    near };
}

TEST_CASE(bulletin_single_writer_many_readers_no_torn_fields)
{
    Bulletin board;
    constexpr Seq total = 20000;
    const auto verify = [&](const Latest& out) {
        CHECK(out.revision >= 1 && out.revision <= total);
        const auto r = bulletin_pattern(static_cast<Seq>(out.revision));
        bulletin_check(out, Latest{ out.revision, r.raw.source, r.raw.seq,
                                    r.raw.captured, r.filtered, r.near });
    };
    board.publish(bulletin_pattern(1));
    Errors e;
    std::array<std::thread, 4> readers;
    std::atomic<unsigned> ready{ 0 };
    std::atomic<bool> start{ false };
    e.capture([&] {
        for (auto& thread : readers)
        {
            thread = std::thread([&] {
                e.capture([&] {
                    ++ready;
                    CHECK(await_condition([&] { return start.load(); }));
                    Latest out{};
                    for (unsigned i = 0; i < total; ++i)
                    {
                        const Latest before = out;
                        if (board.try_read(out, 1 + i % 3))
                        {
                            CHECK(out.revision >= before.revision);
                            verify(out);
                        }
                        else
                        {
                            bulletin_check(out, before);
                        }
                    }
                });
            });
        }
        CHECK(await_condition([&] { return ready.load() == readers.size(); }));
        start = true;
        for (Seq i = 2; i <= total; ++i)
        {
            board.publish(bulletin_pattern(i));
            if (i % 256 == 0)
            {
                std::this_thread::yield();
            }
        }
    });
    start = true;
    for (auto& thread : readers)
    {
        if (thread.joinable())
        {
            thread.join();
        }
    }
    e.rethrow();
    Latest final_read{};
    CHECK(board.try_read(final_read, 1));
    CHECK_EQ(final_read.revision, static_cast<Count>(total));
    verify(final_read);
}

#endif  // PULSE_ADVANCED

}  // namespace

#else

#include <fstream>

namespace pulse::cli
{

constexpr const char* sensor_names[]{ "Gyro", "Wheel", "Range" };
constexpr const char* verdict_names[]{ "Accepted",  "BadSource",
                                       "BadValue",  "Future",
                                       "Stale",     "Duplicate",
                                       "Reordered", "ClockRegression" };
constexpr const char* status_names[]{ "Ok",      "Replaced", "Full",
                                      "Timeout", "Closed",   "Aborted" };

void usage()
{
    std::cout << "Pulse | C++17 sensor lab\n"
              << "  pulse --probe\n"
              << "  pulse --demo\n"
              << "  pulse --incident\n"
              << "  pulse --stream [wait|reject|replace] [duration_ms] "
                 "[sink_us] [output.csv]\n"
#if defined(PULSE_ADVANCED)
              << "  pulse --sync-demo\n"
#endif
              << "  pulse_tests [--list|test_name|prefix]\n";
}

int probe()
{
    std::atomic<unsigned> started{ 0 };
    std::thread worker([&] { ++started; });
    worker.join();
    if (started.load() != 1)
    {
        return 1;
    }
    std::cout << "[OK] thread + atomic + join. No assignment methods called.\n";
    usage();
    return 0;
}

int demo()
{
    Processor processor;
    const auto print_row = [&](const Sample& sample, Us now) {
        const auto result = processor.process(sample, now);
        std::cout << sensor_names[static_cast<unsigned>(sample.source)] << ','
                  << sample.seq << ',' << sample.captured << ',' << now << ','
                  << sample.value << ','
                  << verdict_names[static_cast<unsigned>(result.verdict)];
        if (result.reading)
        {
            const auto& reading = *result.reading;
            std::cout << ',' << reading.filtered << ',' << reading.age << ','
                      << reading.missing << ',' << reading.near;
        }
        else
        {
            std::cout << ",,,,";
        }
        std::cout << '\n';
    };

    std::cout << "sensor,seq,captured_us,now_us,value,verdict,filtered,age_us,"
                 "missing,near\n";
    Us captured = 0;
    for (auto [seq, distance] : { std::pair<Seq, int>{ 10, 900 },
                                  { 11, 800 },
                                  { 12, 350 },
                                  { 13, 500 },
                                  { 15, 600 },
                                  { 16, 700 },
                                  { 17, 450 } })
    {
        captured += 1000;
        print_row({ Source::Range, seq, captured, distance }, captured);
    }

    print_row({ Source::Gyro, 1, 8000, 100 }, 18001);
    print_row({ Source::Wheel, 5, 18000, 90 }, 18002);
    print_row({ Source::Wheel, 5, 18001, 95 }, 18003);
    print_row({ Source::Wheel, 4, 18002, 80 }, 18004);
    print_row({ Source::Wheel, 6, 18003, 98, false }, 18005);
    return 0;
}

// Replay the same arrivals for both policies, independent of scheduling.
int incident()
{
    for (auto policy : { Policy::Reject, Policy::ReplaceOldest })
    {
        Processor processor;
        Inbox queue;

        (void)processor.process({ Source::Range, 1, 0, 900 }, 0);
        (void)processor.process({ Source::Range, 2, 50000, 800 }, 50000);
        (void)queue.push({ Source::Range, 3, 100000, 300 }, policy);

        unsigned full = 0;
        for (Seq i = 1; i <= 32; ++i)
        {
            if (queue.push({ Source::Gyro, i, 100000 + 2500 * i, 100 },
                           policy) == Status::Full)
            {
                ++full;
            }
        }
        queue.close();

        Sample item;
        bool saw_near = false;
        while (queue.pop(item) == Status::Ok)
        {
            const auto result = processor.process(item, 180000);
            if (result.reading && result.reading->near)
            {
                saw_near = true;
            }
        }

        const auto after =
            processor.process({ Source::Range, 4, 200000, 900 }, 200000);
        const auto& reading = after.reading.value();
        std::cout << (policy == Policy::Reject ? "reject " : "replace")
                  << " full=" << full
                  << " evicted=" << queue.inventory().evicted
                  << " saw_near=" << saw_near
                  << " next_range_missing=" << reading.missing
                  << " next_range_near=" << reading.near << '\n';
    }
    return 0;
}

Us number(const char* arg, Us low, Us high)
{
    const std::string text(arg);
    std::size_t end = 0;
    const auto value = std::stoll(text, &end);
    if (end != text.size() || value < low || value > high)
    {
        throw std::invalid_argument("argument out of range");
    }
    return value;
}

int simulated_value(std::size_t id, Seq seq)
{
    switch (id)
    {
        case 0:
            return (static_cast<int>(seq % 40) - 20) * 80;
        case 1:
            return 600 + static_cast<int>(seq % 30) - 15;
        default:
            return seq % 12 == 3 ? 280 : (seq % 12 == 4 ? 410 : 850);
    }
}

int stream(int argc, char** argv)
{
    using namespace std::chrono;
    const std::string_view mode = argc > 2 ? argv[2] : "wait";
    Policy policy = Policy::Wait;
    if (mode == "reject")
    {
        policy = Policy::Reject;
    }
    else if (mode == "replace")
    {
        policy = Policy::ReplaceOldest;
    }
    else if (mode != "wait")
    {
        throw std::invalid_argument("expected wait, reject, or replace");
    }

    const Us duration_us = (argc > 3 ? number(argv[3], 1, 60000) : 1000) * 1000;
    const Us delay_us = argc > 4 ? number(argv[4], 0, 100000) : 0;

    const std::array<Us, sources> periods_us{ 2500, 10000, 50000 };
    std::vector<Reading> rows;
    std::size_t scheduled = 0;

    for (Us period : periods_us)
    {
        scheduled +=
            static_cast<std::size_t>((duration_us + period - 1) / period);
    }
    rows.reserve(scheduled);

    Pipeline pipeline;
    Feeds feeds;
    const auto origin = Clock::now() + milliseconds(10);
    for (std::size_t id = 0; id < sources; ++id)
    {
        feeds[id].policy = policy;
        feeds[id].next = [&, id,
                          seq = Seq{ 0 }]() mutable -> std::optional<Sample> {
            const Us captured = periods_us[id] * seq;
            if (captured >= duration_us)
            {
                return std::nullopt;
            }

            // Keep the scheduled capture time even if the producer wakes late.
            std::this_thread::sleep_until(origin + microseconds(captured));
            ++seq;
            return Sample{ static_cast<Source>(id), seq, captured,
                           simulated_value(id, seq) };
        };
    }

    const auto now = [&] {
        return duration_cast<microseconds>(Clock::now() - origin).count();
    };

    const auto report = pipeline.run(feeds, now, [&](const Reading& value) {
        rows.push_back(value);
        if (delay_us)
        {
            std::this_thread::sleep_for(microseconds(delay_us));
        }
    });

    const auto& queue = report.queue;
    const auto& totals = report.totals;
    std::cout << "policy=" << mode << " scheduled=" << scheduled
              << " elapsed_us=" << now() << " peak=" << queue.peak
              << " inserted=" << queue.inserted << " popped=" << queue.popped
              << " evicted=" << queue.evicted
              << " discarded=" << queue.discarded << '\n';

    std::cout << "push";
    for (std::size_t i = 0; i < totals.pushes.size(); ++i)
    {
        std::cout << ' ' << status_names[i] << '=' << totals.pushes[i];
    }

    std::cout << "\nverdict";
    for (std::size_t i = 0; i < totals.results.size(); ++i)
    {
        std::cout << ' ' << verdict_names[i] << '=' << totals.results[i];
    }
    std::cout << "\nmissing=" << totals.missing
              << " near_samples=" << totals.near_samples
              << " accepted_max_age_us=" << totals.max_age << '\n';

    for (std::size_t id = 0; id < sources; ++id)
    {
        std::vector<Us> ages;
        for (const auto& reading : rows)
        {
            if (static_cast<std::size_t>(reading.raw.source) == id)
            {
                ages.push_back(reading.age);
            }
        }

        std::sort(ages.begin(), ages.end());
        std::cout << sensor_names[id] << " accepted=" << ages.size();
        if (!ages.empty())
        {
            std::cout << " p50_us=" << ages[(ages.size() - 1) / 2]
                      << " p99_us=" << ages[(ages.size() * 99 + 99) / 100 - 1]
                      << " max_us=" << ages.back();
        }
        std::cout << '\n';
    }

    if (argc == 6)
    {
        std::ofstream output(argv[5]);
        if (!output)
        {
            throw std::runtime_error("cannot open output CSV");
        }
        output << "sensor,seq,captured_us,value,filtered,age_us,missing,near\n";
        for (const auto& reading : rows)
        {
            output << sensor_names[static_cast<unsigned>(reading.raw.source)]
                   << ',' << reading.raw.seq << ',' << reading.raw.captured
                   << ',' << reading.raw.value << ',' << reading.filtered << ','
                   << reading.age << ',' << reading.missing << ','
                   << reading.near << '\n';
        }
        output.close();
        if (!output)
        {
            throw std::runtime_error("CSV write failed");
        }
    }
    return 0;
}

#if defined(PULSE_ADVANCED)

int sync_demo()
{
    Synchronizer sync;
    sync.add({ Source::Wheel, 1, 450, 621 });
    sync.add({ Source::Range, 1, 100, 530 });
    if (sync.next(2599))
    {
        throw std::runtime_error("unexpected early match");
    }

    sync.add({ Source::Gyro, 1, 2600, 1000 });
    const auto bundle = sync.next(2600);
    if (!bundle)
    {
        throw std::runtime_error("expected a bundle");
    }

    sync.add({ Source::Range, 2, 2600, 615 });
    std::cout << "skew_us=" << bundle->skew
              << " matched=" << sync.stats().matched
              << " late=" << sync.stats().late << '\n';
    return 0;
}

#endif  // PULSE_ADVANCED

int execute(int argc, char** argv)
{
    const std::string_view cmd = argc == 1 ? "--probe" : argv[1];

    if (cmd == "--probe" && argc <= 2)
    {
        return probe();
    }
    if (cmd == "--demo" && argc == 2)
    {
        return demo();
    }
    if (cmd == "--incident" && argc == 2)
    {
        return incident();
    }
    if (cmd == "--stream" && argc <= 6)
    {
        return stream(argc, argv);
    }
#if defined(PULSE_ADVANCED)
    if (cmd == "--sync-demo" && argc == 2)
    {
        return sync_demo();
    }
#endif

    usage();
    return (cmd == "--help" && argc == 2) ? 0 : 2;
}

}  // namespace pulse::cli

int main(int argc, char** argv)
{
    try
    {
        return pulse::cli::execute(argc, argv);
    }
    catch (const std::exception& e)
    {
        std::cerr << "Pulse: " << e.what() << '\n';
    }
    catch (...)
    {
        std::cerr << "Pulse: unknown error\n";
    }
    return 1;
}

#endif  // PULSE_TESTS
