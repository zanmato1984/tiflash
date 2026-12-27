#pragma once

#include <Core/Types.h>
#include <IO/Buffer/WriteBufferFromString.h>
#include <IO/Buffer/WriteBufferValidUTF8.h>
#include <google/protobuf/unknown_field_set.h>
#include <simdjson.h>
#include <tipb/select.pb.h>

namespace DB::TiForthBound
{
// Optional bytes mysql_message = 3 in tipb.Error. The pinned TiFlash
// protobuf predates this field and preserves it in its native unknown fields.
inline constexpr int mysql_message_field = 3;

inline void setWireMessage(tipb::Error & error, const String & message)
{
    if (simdjson::validate_utf8(message))
    {
        error.set_msg(message);
        return;
    }
    WriteBufferFromOwnString display;
    {
        WriteBufferValidUTF8 utf8(display, false);
        utf8.write(message.data(), message.size());
    }
    error.set_msg(display.releaseStr());
    error.mutable_unknown_fields()->AddLengthDelimited(mysql_message_field, message);
}

// The error a coprocessor response carries. With the TiForth switch off the
// message is upstream's, byte for byte, as plan.md C-1 requires of the off
// arm. With it on, a message that is not UTF-8 is displayed sanitized and its
// MySQL bytes travel in mysql_message.
inline void setErrorMessage(bool tiforth_enabled, tipb::Error & error, const String & message)
{
    if (tiforth_enabled)
        setWireMessage(error, message);
    else
        error.set_msg(message);
}

inline const String & mysqlMessage(const tipb::Error & error)
{
    const auto & fields = error.unknown_fields();
    for (int i = 0; i < fields.field_count(); ++i)
    {
        const auto & field = fields.field(i);
        if (field.number() == mysql_message_field
            && field.type() == google::protobuf::UnknownField::TYPE_LENGTH_DELIMITED)
            return field.length_delimited();
    }
    return error.msg();
}
} // namespace DB::TiForthBound
