#pragma once

#include <stddef.h>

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
