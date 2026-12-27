#pragma once

#include <Poco/JSON/Array.h>

#include <atomic>
#include <array>
#include <exception>
#include <memory>
#include <vector>

#include "../../projection/tiflash/Projection.h"
#include "LocateBridge.h"

namespace DB::TiForthProjectionPipeline
{
// Used only while the dedicated refusal query is executing. The harness serializes queries.
struct LocateRefusal
{
    std::exception_ptr original;
    unsigned attempts = 0;
};
struct DualWorkerProof
{
    std::shared_ptr<TiForthProjection::Audit> audit = std::make_shared<TiForthProjection::Audit>();
    Poco::JSON::Array::Ptr input = new Poco::JSON::Array, output = new Poco::JSON::Array;
    Poco::JSON::Array::Ptr evaluation_input = new Poco::JSON::Array;
    std::vector<size_t> grant_charges;
    size_t refunded_bytes = 0;
    size_t reader_pages = 0, reader_eof = 0;
    uintptr_t source_id = 0, reader_id = 0;
    uintptr_t host_projection = 0;
    std::string reader_thread;
    LocateTrace evaluation{};
};
struct LocateQueryControl
{
    explicit LocateQueryControl(LocateRefusal * refusal) : denial(refusal) {}
    LocateRefusal * denial;
    bool constant_mock_haystack = false;
    Poco::JSON::Array::Ptr mock_source_pages;
    Columns mock_input_null_maps;
    std::atomic_size_t literal_releases{0};
    std::vector<LocateDispatch> dispatches;
    std::vector<size_t> grant_charges;
    std::array<size_t, 2> overload_calls{};
    std::array<size_t, 3> dual_input_slots{};
    std::array<std::string, 3> dual_input_names{};
    size_t dual_bindings = 0;
    std::vector<DualWorkerProof> workers;
};
void observeLocateQuery(LocateQueryControl *);
LocateQueryControl * locateQueryObservation();
} // namespace DB::TiForthProjectionPipeline

namespace DB
{
void registerBinaryLocateFrom();
}
