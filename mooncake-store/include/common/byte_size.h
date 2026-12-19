#pragma once

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstdint>
#include <exception>
#include <iomanip>
#include <limits>
#include <optional>
#include <sstream>
#include <string>

namespace mooncake {

[[nodiscard]] inline std::string byte_size_to_string(uint64_t bytes) {
    constexpr double kKiB = 1024.0;
    constexpr double kMiB = kKiB * 1024.0;
    constexpr double kGiB = kMiB * 1024.0;
    constexpr double kTiB = kGiB * 1024.0;

    std::ostringstream oss;
    oss << std::fixed << std::setprecision(2);
    if (static_cast<int64_t>(bytes) == std::numeric_limits<int64_t>::max()) {
        oss << "infinite";
    } else if (bytes >= static_cast<uint64_t>(kTiB)) {
        oss << bytes / kTiB << " TB";
    } else if (bytes >= static_cast<uint64_t>(kGiB)) {
        oss << bytes / kGiB << " GB";
    } else if (bytes >= static_cast<uint64_t>(kMiB)) {
        oss << bytes / kMiB << " MB";
    } else if (bytes >= static_cast<uint64_t>(kKiB)) {
        oss << bytes / kKiB << " KB";
    } else {
        oss.unsetf(std::ios::fixed);
        oss << bytes << " B";
    }
    return oss.str();
}

[[nodiscard]] inline std::optional<uint64_t> try_string_to_byte_size(
    const std::string& str) {
    if (str.empty()) {
        return std::nullopt;
    }

    std::string value_string = str;
    const auto first_non_ws = value_string.find_first_not_of(" \t\r\n");
    if (first_non_ws == std::string::npos) {
        return std::nullopt;
    }
    value_string.erase(0, first_non_ws);
    value_string.erase(value_string.find_last_not_of(" \t\r\n") + 1);
    if (value_string == "infinite") {
        return std::numeric_limits<uint64_t>::max();
    }

    size_t unit_offset = 0;
    double value = 0;
    try {
        value = std::stod(value_string, &unit_offset);
    } catch (const std::exception&) {
        return std::nullopt;
    }
    if (!std::isfinite(value) || value < 0 || std::signbit(value)) {
        return std::nullopt;
    }

    auto to_uint64 = [](double scaled) -> std::optional<uint64_t> {
        if (!std::isfinite(scaled) || scaled < 0 ||
            scaled >=
                static_cast<double>(std::numeric_limits<uint64_t>::max())) {
            return std::nullopt;
        }
        return static_cast<uint64_t>(scaled);
    };

    if (unit_offset >= value_string.length()) {
        return to_uint64(value);
    }

    std::string unit = value_string.substr(unit_offset);
    const auto unit_start = unit.find_first_not_of(" \t\r\n");
    if (unit_start == std::string::npos) {
        return to_uint64(value);
    }
    unit.erase(0, unit_start);
    std::transform(unit.begin(), unit.end(), unit.begin(),
                   [](unsigned char c) -> char { return std::toupper(c); });

    constexpr double kKiB = 1024.0;
    constexpr double kMiB = kKiB * 1024.0;
    constexpr double kGiB = kMiB * 1024.0;
    constexpr double kTiB = kGiB * 1024.0;
    if (unit == "KB" || unit == "K" || unit == "KIB") {
        return to_uint64(value * kKiB);
    }
    if (unit == "MB" || unit == "M" || unit == "MIB") {
        return to_uint64(value * kMiB);
    }
    if (unit == "GB" || unit == "G" || unit == "GIB") {
        return to_uint64(value * kGiB);
    }
    if (unit == "TB" || unit == "T" || unit == "TIB") {
        return to_uint64(value * kTiB);
    }
    if (unit == "B" || unit.empty()) {
        return to_uint64(value);
    }
    return std::nullopt;
}

[[nodiscard]] inline uint64_t string_to_byte_size(const std::string& str) {
    return try_string_to_byte_size(str).value_or(0);
}

}  // namespace mooncake
