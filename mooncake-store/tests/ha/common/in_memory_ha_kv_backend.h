#pragma once

#include <condition_variable>
#include <map>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

#include "ha/kv/ha_kv_backend.h"

namespace mooncake::test {

class InMemoryHaKvBackend : public HaKvBackend {
   public:
    explicit InMemoryHaKvBackend(bool supports_txn = true)
        : supports_txn_(supports_txn) {}

    void FailNextTxns(ErrorCode error) {
        std::lock_guard lock(mu_);
        forced_txn_error_ = error;
    }

    void BlockWrites() {
        std::lock_guard lock(block_mu_);
        block_writes_ = true;
    }

    void ReleaseWrites() {
        std::lock_guard lock(block_mu_);
        block_writes_ = false;
        block_cv_.notify_all();
    }

    void WaitUntilWriteEntered() {
        std::unique_lock lock(block_mu_);
        entered_cv_.wait(lock, [this] { return write_entered_; });
    }

    ErrorCode Get(std::string_view key, std::string& value) override {
        std::lock_guard lock(mu_);
        auto it = kvs_.find(std::string(key));
        if (it == kvs_.end()) {
            return ErrorCode::ETCD_KEY_NOT_EXIST;
        }
        value = it->second;
        return ErrorCode::OK;
    }

    ErrorCode Put(std::string_view key, std::string_view value) override {
        std::lock_guard lock(mu_);
        kvs_[std::string(key)] = std::string(value);
        return ErrorCode::OK;
    }

    ErrorCode Range(std::string_view begin_key, std::string_view end_key,
                    size_t limit, std::vector<KvPair>& kvs) override {
        std::lock_guard lock(mu_);
        kvs.clear();
        for (auto it = kvs_.lower_bound(std::string(begin_key));
             it != kvs_.end() && it->first < end_key; ++it) {
            kvs.push_back({.key = it->first, .value = it->second});
            if (limit != 0 && kvs.size() >= limit) {
                break;
            }
        }
        return ErrorCode::OK;
    }

    ErrorCode DeleteRange(std::string_view begin_key,
                          std::string_view end_key) override {
        std::lock_guard lock(mu_);
        auto first = kvs_.lower_bound(std::string(begin_key));
        auto last = kvs_.lower_bound(std::string(end_key));
        kvs_.erase(first, last);
        return ErrorCode::OK;
    }

    bool SupportsTxn() const override { return supports_txn_; }

    ErrorCode Txn(const KvTxn& txn) override {
        {
            std::unique_lock lock(block_mu_);
            if (block_writes_) {
                write_entered_ = true;
                entered_cv_.notify_all();
                block_cv_.wait(lock, [this] { return !block_writes_; });
            }
        }
        std::lock_guard lock(mu_);
        if (forced_txn_error_ != ErrorCode::OK) {
            return forced_txn_error_;
        }
        for (const auto& cmp : txn.compares) {
            auto it = kvs_.find(cmp.key);
            if (cmp.kind == KvCompareKind::kKeyNotExists) {
                if (it != kvs_.end()) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            } else if (cmp.kind == KvCompareKind::kValueEquals) {
                if (it == kvs_.end() || it->second != cmp.expected_value) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            }
        }
        for (const auto& put : txn.puts) {
            kvs_[put.key] = put.value;
        }
        return ErrorCode::OK;
    }

   private:
    bool supports_txn_{true};
    std::mutex mu_;
    std::map<std::string, std::string> kvs_;
    ErrorCode forced_txn_error_{ErrorCode::OK};

    std::mutex block_mu_;
    std::condition_variable block_cv_;
    std::condition_variable entered_cv_;
    bool block_writes_{false};
    bool write_entered_{false};
};

}  // namespace mooncake::test
