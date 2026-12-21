#pragma once

#include <stddef.h>
#include <stdint.h>

#include <optional>
#include <string>
#include <string_view>

// A failed bridge call (a failure status or a null handle) leaves its reason
// on the calling thread. Take it on that thread right after the failed call,
// before any other bridge call. Statuses that are not failures (EOF, more
// input, a soft stop, a native quota refusal) leave nothing.
extern "C" {
// Calls write once with the pending UTF-8 reason, which is borrowed for that
// call only, and clears it. Returns false without calling write when there is
// none. write must not throw.
bool tiforth_bridge_take_failure(void * state, void (*write)(void * state, const char * text, size_t len));
// The same, and write also receives the failure's kind (FailureKind) and, for
// a decline, its scope (DeclineScope; 0 otherwise).
bool tiforth_bridge_take_classified_failure(
    void * state,
    void (*write)(void * state, uint32_t kind, uint32_t scope, const char * text, size_t len));
}

namespace DB::TiForthBridge
{
namespace detail
{
inline void copyFailure(void * state, const char * text, size_t len) noexcept
{
    auto & out = *static_cast<std::optional<std::string> *>(state);
    try
    {
        out.emplace(text, len);
    }
    catch (...)
    {
        // The call still failed; only its text could not be copied.
        out.emplace();
    }
}
} // namespace detail

// How a failure relates to the host's request (failure.rs, FailureKind). Only
// a fragment constructor classifies its failure; any other is an Error.
enum class FailureKind : uint32_t
{
    // An execution or host failure: the statement fails.
    Error = 0,
    // TiForth does not support the request: the host may run it natively.
    Decline = 1,
    // The host's request broke the bridge contract: an internal error.
    Mismatch = 2,
};

// The part of the request a decline is about (failure.rs, DeclineScope), from
// the binding step that refused it. The host picks its inventory code from it.
enum class DeclineScope : uint32_t
{
    None = 0,
    // The execution phase or mode: a streaming, local or parallel shape.
    Phase = 1,
    // A grouping key.
    Key = 2,
    // An aggregate function other than COUNT, or its value type.
    Function = 3,
    // A COUNT or COUNT DISTINCT call.
    Count = 4,
};

struct ClassifiedFailure
{
    FailureKind kind = FailureKind::Error;
    // Set only for a Decline.
    DeclineScope scope = DeclineScope::None;
    // Empty when the reason could not be copied.
    std::string reason;
};

namespace detail
{
// A kind or a decline scope this header does not know cannot be declined:
// it is read as a Mismatch, an internal error.
inline ClassifiedFailure classify(uint32_t kind, uint32_t scope) noexcept
{
    if (kind == static_cast<uint32_t>(FailureKind::Error) && scope == 0)
        return {FailureKind::Error, DeclineScope::None, {}};
    if (kind == static_cast<uint32_t>(FailureKind::Decline) && scope >= static_cast<uint32_t>(DeclineScope::Phase)
        && scope <= static_cast<uint32_t>(DeclineScope::Count))
        return {FailureKind::Decline, static_cast<DeclineScope>(scope), {}};
    return {FailureKind::Mismatch, DeclineScope::None, {}};
}

inline void copyClassifiedFailure(void * state, uint32_t kind, uint32_t scope, const char * text, size_t len) noexcept
{
    auto & out = *static_cast<std::optional<ClassifiedFailure> *>(state);
    out.emplace(classify(kind, scope));
    try
    {
        out->reason.assign(text, len);
    }
    catch (...)
    {
        // The call still failed; only its text could not be copied.
    }
}
} // namespace detail

// The kind and reason of the previous failed bridge call on this thread.
inline std::optional<ClassifiedFailure> takeClassifiedFailure()
{
    std::optional<ClassifiedFailure> failure;
    tiforth_bridge_take_classified_failure(&failure, detail::copyClassifiedFailure);
    return failure;
}

// The reason the previous bridge call on this thread failed, if it left one.
inline std::optional<std::string> takeFailure()
{
    std::optional<std::string> reason;
    tiforth_bridge_take_failure(&reason, detail::copyFailure);
    return reason;
}

// "<what>: <reason>" for an already taken reason.
inline std::string describeFailure(std::string_view what, const std::optional<std::string> & reason)
{
    std::string message(what);
    message += ": ";
    if (!reason)
        message += "the TiForth bridge left no failure reason";
    else if (reason->empty())
        message += "the TiForth bridge failure reason could not be copied";
    else
        message += *reason;
    return message;
}

// Take this thread's reason and describe the failed operation with it.
inline std::string failureMessage(std::string_view what)
{
    return describeFailure(what, takeFailure());
}
} // namespace DB::TiForthBridge
