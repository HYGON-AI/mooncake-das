#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <utility>

#include "deadline_scheduler.h"

namespace mooncake::moonindex {

// Use the existing FileStorage GC loop when it can supply the requested
// cadence. Backends without that loop share one Store deadline scheduler.
class BucketFdSweeper {
    struct State;
    using Ticket = std::weak_ptr<State>;
    using Timer = DeadlineScheduler<Ticket>;
    using Clock = Timer::Clock;
    using Period = std::chrono::milliseconds;

    struct State {
        State(Timer& timer, Period interval, std::function<void()> sweep)
            : timer(timer),
              interval(interval),
              next(Clock::now() + interval),
              sweep(std::move(sweep)) {}

        // Serialize the two triggers and drain a running sweep on exit.
        // This gate is never acquired by a foreground file operation.
        std::mutex gate;
        std::atomic<bool> stopping{false};
        Timer& timer;
        const Period interval;
        Clock::time_point next;
        std::function<void()> sweep;
        bool gc = false;

        void Run(Clock::time_point now) {
            if (now < next) return;
            next = now + interval;
            sweep();
        }
    };

    static void Tick(const Ticket& ticket) {
        auto state = ticket.lock();
        if (!state) return;
        std::lock_guard lock(state->gate);
        const auto now = Clock::now();
        if (state->stopping || state->gc || now < state->next) return;
        state->Run(now);
        if (!state->stopping) state->timer.Schedule(ticket, state->next);
    }

    static std::shared_ptr<Timer> SharedTimer() {
        static auto timer = std::make_shared<Timer>(Tick);
        return timer;
    }

    void Cancel() {
        timer_->RemoveIf(
            [this](const Ticket& ticket) { return ticket.lock() == state_; });
    }

   public:
    BucketFdSweeper(Period period, std::function<void()> sweep)
        : timer_(SharedTimer()),
          state_(std::make_shared<State>(*timer_, period, std::move(sweep))) {
        timer_->Schedule(state_, state_->next);
    }

    BucketFdSweeper(const BucketFdSweeper&) = delete;
    BucketFdSweeper& operator=(const BucketFdSweeper&) = delete;

    ~BucketFdSweeper() {
        state_->stopping = true;
        std::lock_guard lock(state_->gate);
        state_->sweep = {};
        Cancel();
    }

    void BufferGc(Period period) {
        std::lock_guard lock(state_->gate);
        const bool use_gc =
            period.count() > 0 && state_->interval % period == Period::zero();
        if (use_gc != state_->gc) {
            state_->gc = use_gc;
            if (use_gc) {
                Cancel();
            } else {
                timer_->Schedule(state_, state_->next);
            }
        }
        if (use_gc) state_->Run(Clock::now());
    }

   private:
    // Only the owner retains the scheduler. A queued ticket owns neither
    // the backend nor the timer, even during process shutdown.
    const std::shared_ptr<Timer> timer_;
    const std::shared_ptr<State> state_;
};

}  // namespace mooncake::moonindex
