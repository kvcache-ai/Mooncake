#pragma once

#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace mooncake {

// The last queue capture retires its keys, including on submission failure or cancellation.
class PrefetchJobs {
    struct State {
        std::mutex mutex;
        std::unordered_map<std::string, size_t> counts;
    };

    struct Ticket {
        std::shared_ptr<State> state;
        std::vector<std::string> keys;

        ~Ticket()
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            for (const auto &key : keys) {
                auto it = state->counts.find(key);
                if (it != state->counts.end() && --it->second == 0) {
                    state->counts.erase(it);
                }
            }
        }
    };

public:
    std::shared_ptr<Ticket> Track(const std::vector<std::string> &keys)
    {
        auto ticket = std::make_shared<Ticket>();
        ticket->state = state_;
        ticket->keys.reserve(keys.size());
        std::lock_guard<std::mutex> lock(state_->mutex);
        for (const auto &key : keys) {
            ticket->keys.push_back(key);
            ++state_->counts[key];
        }
        return ticket;
    }

    bool Active(const std::string &key) const
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->counts.count(key) != 0;
    }

private:
    std::shared_ptr<State> state_ = std::make_shared<State>();
};

} // namespace mooncake
