#pragma once
#include <atomic>
#include <condition_variable>
#include <optional>

#include "../../projection/tiflash-pipeline/State.h"

namespace DB::tests
{
using ProjectionJson = TiForthProjectionPipeline::Json;
using ProjectionArray = TiForthProjectionPipeline::Array;

// The host fixture runs one statement at a time. Pipeline tasks and the caller
// can overlap, and a final alias can be released on another thread.
struct ProjectionControl
{
    String kind, label;
    bool enabled, repeated;
    std::vector<Names> constants;
    ProjectionArray::Ptr inputs = new ProjectionArray, outputs = new ProjectionArray;
    ProjectionArray::Ptr input_layout = new ProjectionArray, result_layout = new ProjectionArray;
    std::vector<ColumnPtr> originals;
    Block retained;
    size_t alias_pages = 0;
    std::mutex mutex;
    std::condition_variable page_delivered;
    bool saw_first = false;
    std::exception_ptr original;
    String error_class, error_message;
    bool original_exception = false;

    struct Call
    {
        bool allocation;
        size_t bytes, charge;
        Int64 before, after, limit;
        int status;
        uintptr_t address;
    };
    struct Reservation
    {
        Int64 before, charge, after, original_limit, restored_limit;
    };
    std::vector<Call> calls;
    std::optional<Reservation> reservation;
    std::exception_ptr observation_error;

    ProjectionControl(String kind_, String label_, bool enabled_, bool repeated_);
    ~ProjectionControl();
    void received(const Block & block);
    void diagnose(std::exception_ptr error);
    void record(Call call) noexcept;
    ProjectionJson::Ptr finish();
};

void observeProjectionInput(Block &);
FlashMemory projectionControlMemory(const std::shared_ptr<TiForthBlocks::Account> &);
} // namespace DB::tests
