#pragma once
#include "kdb.h"
#include "wire.h"
#include <charconv>
#include <vgi/function.h>

namespace kdb {
// DuckDB serializes the write sink. Keep its batches on disk in input order so
// FINALIZE can replay one at a time, even in a different worker process. An
// indexed log avoids a directory walk on every append.
class BatchLog {
    vgi::FunctionStorage& storage_;
    std::string scope_, prefix_;

    uint64_t count() const {
        auto value = storage_.kv_get(scope_, prefix_ + "count");
        if (!value)
            return 0;
        uint64_t n = 0;
        auto end = value->data() + value->size();
        auto [pos, error] = std::from_chars(value->data(), end, n);
        require(error == std::errc{} && pos == end && n < UINT64_MAX, "invalid kdb batch count");
        return n;
    }

public:
    explicit BatchLog(const vgi::ProcessParams& p)
        : storage_(*p.storage), scope_(p.execution_id), prefix_("kdb.copy.") {}

    static BatchLog insert(const vgi::ProcessParams& p) {
        require(p.transaction_opaque_data && !p.transaction_opaque_data->empty(),
                "kdb INSERT requires a VGI transaction");
        BatchLog log(p);
        // Reclaim interrupted INSERTs during transaction rollback.
        log.scope_ = vgi::transaction_scope(*p.transaction_opaque_data);
        log.prefix_ = "kdb.insert." + p.execution_id + ".";
        return log;
    }

    void append(const Batch& batch) const {
        auto index = count();
        storage_.kv_put(scope_, prefix_ + std::to_string(index), vgi::wire::encode_ipc(batch));
        storage_.kv_put(scope_, prefix_ + "count", std::to_string(index + 1));
    }

    void drain(auto consume) const {
        auto n = count();
        for (uint64_t i = 0; i < n; ++i) {
            auto key = prefix_ + std::to_string(i);
            auto data = storage_.kv_get(scope_, key);
            require(data.has_value(), "missing kdb batch " + std::to_string(i));
            auto batch = vgi::wire::decode_ipc(*data);
            require(batch != nullptr, "invalid kdb batch");
            check(batch->ValidateFull());
            consume(batch);
            storage_.kv_del(scope_, key);
        }
        storage_.kv_del(scope_, prefix_ + "count");
    }
};
} // namespace kdb
