#include "config/config_schema.h"

#include <cctype>
#include <cerrno>
#include <charconv>
#include <cstdlib>
#include <stdexcept>
#include <string>
#include <string_view>

#include "default_config.h"
#include "duration_utils.h"
#include "environ.h"

namespace mooncake {

const char* ToString(ConfigOrigin origin) {
    switch (origin) {
        case ConfigOrigin::kDefault:
            return "default";
        case ConfigOrigin::kFile:
            return "file";
        case ConfigOrigin::kCli:
            return "cli";
        case ConfigOrigin::kEnv:
            return "env";
        case ConfigOrigin::kDerived:
            return "derived";
        case ConfigOrigin::kNormalized:
            return "normalized";
    }
    return "default";
}

const char* ToString(CliValueKind kind) {
    switch (kind) {
        case CliValueKind::kBool:
            return "bool";
        case CliValueKind::kInt32:
            return "int32";
        case CliValueKind::kUInt32:
            return "uint32";
        case CliValueKind::kInt64:
            return "int64";
        case CliValueKind::kUInt64:
            return "uint64";
        case CliValueKind::kDouble:
            return "double";
        case CliValueKind::kString:
            return "string";
    }
    return "string";
}

void SetConfigOrigin(ConfigOriginMap& origins, std::string key,
                     ConfigOrigin origin, std::string detail) {
    if (origin == ConfigOrigin::kDefault && detail.empty()) {
        origins.erase(key);
        return;
    }
    origins.insert_or_assign(std::move(key),
                             ConfigProvenance{origin, std::move(detail)});
}

void CliFlagMap::Set(std::string name, bool value) {
    values_.insert_or_assign(std::move(name), CliFlagValue(value));
}
void CliFlagMap::Set(std::string name, double value) {
    values_.insert_or_assign(std::move(name), CliFlagValue(value));
}
void CliFlagMap::Set(std::string name, std::string value) {
    values_.insert_or_assign(std::move(name), CliFlagValue(std::move(value)));
}
void CliFlagMap::Set(std::string name, const char* value) {
    values_.insert_or_assign(std::move(name), CliFlagValue(std::string(value)));
}
void CliFlagMap::SetInt(std::string name, int32_t v) {
    values_.insert_or_assign(std::move(name), CliFlagValue(v));
}
void CliFlagMap::SetInt(std::string name, uint32_t v) {
    values_.insert_or_assign(std::move(name), CliFlagValue(v));
}
void CliFlagMap::SetInt(std::string name, int64_t v) {
    values_.insert_or_assign(std::move(name), CliFlagValue(v));
}
void CliFlagMap::SetInt(std::string name, uint64_t v) {
    values_.insert_or_assign(std::move(name), CliFlagValue(v));
}

const CliFlagValue* CliFlagMap::Find(std::string_view name) const {
    const auto it = values_.find(name);
    return it == values_.end() ? nullptr : &it->second;
}

std::string RedactSingleUriCredentials(std::string_view input) {
    const size_t scheme_pos = input.find("://");
    if (scheme_pos == std::string_view::npos) {
        return std::string(input);
    }
    const size_t authority_start = scheme_pos + 3;
    const size_t authority_end = input.find_first_of("/?#", authority_start);
    const std::string_view authority =
        authority_end == std::string_view::npos
            ? input.substr(authority_start)
            : input.substr(authority_start, authority_end - authority_start);
    const size_t at_pos = authority.rfind('@');
    if (at_pos == std::string_view::npos) {
        return std::string(input);
    }
    std::string redacted;
    redacted.reserve(input.size());
    redacted.append(input.substr(0, authority_start));
    redacted.append("<redacted>@");
    redacted.append(input.substr(authority_start + at_pos + 1));
    return redacted;
}

std::string RedactUriListCredentials(std::string_view input) {
    std::string result;
    result.reserve(input.size());
    size_t pos = 0;
    while (pos <= input.size()) {
        const size_t sep = input.find_first_of(";,", pos);
        const std::string_view token = sep == std::string_view::npos
                                           ? input.substr(pos)
                                           : input.substr(pos, sep - pos);
        result.append(RedactSingleUriCredentials(token));
        if (sep == std::string_view::npos) {
            break;
        }
        result.push_back(input[sep]);
        pos = sep + 1;
    }
    return result;
}

namespace config_detail {

void AppendJoined(std::string& dst, std::string_view part,
                  std::string_view sep) {
    if (part.empty()) {
        return;
    }
    if (!dst.empty()) {
        dst.append(sep);
    }
    dst.append(part);
}

namespace {

template <typename ReadFn>
tl::expected<bool, ConfigDiagnostic> ReadFileChecked(const DefaultConfig* file,
                                                     const std::string& key,
                                                     ReadFn&& read_fn) {
    if (file == nullptr || key.empty() || !file->Contains(key)) {
        return false;
    }
    try {
        read_fn(*file, key);
        return true;
    } catch (const std::exception& e) {
        return ConfigFail(
            key, "Invalid value in config file for " + key + ": " + e.what());
    }
}

std::optional<bool> ParseCliBool(std::string_view text) {
    std::string lower;
    lower.reserve(text.size());
    for (unsigned char c : text) {
        lower.push_back(static_cast<char>(std::tolower(c)));
    }
    if (lower == "true" || lower == "t" || lower == "yes" || lower == "y" ||
        lower == "1") {
        return true;
    }
    if (lower == "false" || lower == "f" || lower == "no" || lower == "n" ||
        lower == "0") {
        return false;
    }
    return std::nullopt;
}

template <std::integral T>
    requires(!std::same_as<T, bool>)
std::optional<T> ParseCliInteger(std::string_view text) {
    if (text.empty()) {
        return std::nullopt;
    }
    if (text.front() == '+' && text.size() > 1 &&
        std::isdigit(static_cast<unsigned char>(text[1]))) {
        text.remove_prefix(1);
    }
    T value{};
    const auto [ptr, ec] =
        std::from_chars(text.data(), text.data() + text.size(), value);
    if (ec != std::errc{} || ptr != text.data() + text.size()) {
        return std::nullopt;
    }
    return value;
}

std::optional<double> ParseCliDouble(std::string_view text) {
    if (text.empty() ||
        std::isspace(static_cast<unsigned char>(text.front()))) {
        return std::nullopt;
    }
    std::string copy(text);
    char* end = nullptr;
    errno = 0;
    const double value = std::strtod(copy.c_str(), &end);
    if (end != copy.c_str() + copy.size() || errno == ERANGE) {
        return std::nullopt;
    }
    return value;
}

tl::expected<void, ConfigDiagnostic> ParseAndStoreCliValue(
    const CliFlagSpec& spec, std::string_view raw_val, CliFlagMap& out) {
    switch (spec.kind) {
        case CliValueKind::kBool: {
            auto v = ParseCliBool(raw_val);
            if (!v) {
                return ConfigFail(spec.name, "Invalid boolean value for --" +
                                                 spec.name + ": '" +
                                                 std::string(raw_val) + "'");
            }
            out.Set(spec.name, *v);
            return {};
        }
        case CliValueKind::kInt32: {
            auto v = ParseCliInteger<int32_t>(raw_val);
            if (!v) {
                return ConfigFail(spec.name, "Invalid int32 value for --" +
                                                 spec.name + ": '" +
                                                 std::string(raw_val) + "'");
            }
            out.Set(spec.name, *v);
            return {};
        }
        case CliValueKind::kUInt32: {
            auto v = ParseCliInteger<uint32_t>(raw_val);
            if (!v) {
                return ConfigFail(spec.name, "Invalid uint32 value for --" +
                                                 spec.name + ": '" +
                                                 std::string(raw_val) + "'");
            }
            out.Set(spec.name, *v);
            return {};
        }
        case CliValueKind::kInt64: {
            auto v = ParseCliInteger<int64_t>(raw_val);
            if (!v) {
                return ConfigFail(spec.name, "Invalid int64 value for --" +
                                                 spec.name + ": '" +
                                                 std::string(raw_val) + "'");
            }
            out.Set(spec.name, *v);
            return {};
        }
        case CliValueKind::kUInt64: {
            auto v = ParseCliInteger<uint64_t>(raw_val);
            if (!v) {
                return ConfigFail(spec.name, "Invalid uint64 value for --" +
                                                 spec.name + ": '" +
                                                 std::string(raw_val) + "'");
            }
            out.Set(spec.name, *v);
            return {};
        }
        case CliValueKind::kDouble: {
            auto v = ParseCliDouble(raw_val);
            if (!v) {
                return ConfigFail(spec.name, "Invalid double value for --" +
                                                 spec.name + ": '" +
                                                 std::string(raw_val) + "'");
            }
            out.Set(spec.name, *v);
            return {};
        }
        case CliValueKind::kString:
            out.Set(spec.name, std::string(raw_val));
            return {};
    }
    return {};
}

}  // namespace

tl::expected<bool, ConfigDiagnostic> ReadFileBool(const DefaultConfig* file,
                                                  const std::string& key,
                                                  bool& out) {
    return ReadFileChecked(file, key,
                           [&](const DefaultConfig& f, const std::string& k) {
                               f.GetBool(k, &out, out);
                           });
}

tl::expected<bool, ConfigDiagnostic> ReadFileInt32(const DefaultConfig* file,
                                                   const std::string& key,
                                                   int32_t& out) {
    return ReadFileChecked(file, key,
                           [&](const DefaultConfig& f, const std::string& k) {
                               f.GetInt32(k, &out, out);
                           });
}

tl::expected<bool, ConfigDiagnostic> ReadFileUInt32(const DefaultConfig* file,
                                                    const std::string& key,
                                                    uint32_t& out) {
    return ReadFileChecked(file, key,
                           [&](const DefaultConfig& f, const std::string& k) {
                               f.GetUInt32(k, &out, out);
                           });
}

tl::expected<bool, ConfigDiagnostic> ReadFileInt64(const DefaultConfig* file,
                                                   const std::string& key,
                                                   int64_t& out) {
    return ReadFileChecked(file, key,
                           [&](const DefaultConfig& f, const std::string& k) {
                               f.GetInt64(k, &out, out);
                           });
}

tl::expected<bool, ConfigDiagnostic> ReadFileUInt64(const DefaultConfig* file,
                                                    const std::string& key,
                                                    uint64_t& out,
                                                    bool duration_ms) {
    return ReadFileChecked(file, key,
                           [&](const DefaultConfig& f, const std::string& k) {
                               if (duration_ms) {
                                   f.GetDurationMs(k, &out, out);
                               } else {
                                   f.GetUInt64(k, &out, out);
                               }
                           });
}

tl::expected<bool, ConfigDiagnostic> ReadFileDouble(const DefaultConfig* file,
                                                    const std::string& key,
                                                    double& out) {
    return ReadFileChecked(file, key,
                           [&](const DefaultConfig& f, const std::string& k) {
                               f.GetDouble(k, &out, out);
                           });
}

tl::expected<bool, ConfigDiagnostic> ReadFileString(const DefaultConfig* file,
                                                    const std::string& key,
                                                    std::string& out) {
    return ReadFileChecked(file, key,
                           [&](const DefaultConfig& f, const std::string& k) {
                               f.GetString(k, &out, out);
                           });
}

tl::expected<bool, ConfigDiagnostic> ReadCliDurationMs(
    const CliFlagMap* cli, const std::string& flag,
    const std::string& diag_path, uint64_t& out) {
    auto cli_str = cli->GetAs<std::string>(flag, diag_path);
    if (!cli_str) {
        return tl::make_unexpected(cli_str.error());
    }
    if (!cli_str->has_value()) {
        return false;
    }
    uint64_t parsed = 0;
    std::string err;
    if (!ParseDurationMs(**cli_str, &parsed, &err)) {
        return ConfigFail(diag_path, "Invalid value for " + diag_path + ": " +
                                         **cli_str + ". " + err);
    }
    out = parsed;
    return true;
}

std::optional<std::string> ReadNonEmptyEnv(const Environ* env,
                                           const std::string& var) {
    if (env == nullptr || var.empty()) {
        return std::nullopt;
    }
    auto value = env->Get(var);
    if (!value.has_value() || value->empty()) {
        return std::nullopt;
    }
    return value;
}

}  // namespace config_detail

ConfigSchema::Section ConfigSchema::SectionScope(std::string section) {
    return Section(*this, std::move(section));
}

size_t ConfigSchema::AddEntry(std::string section, std::string name) {
    ConfigEntry entry;
    entry.meta.section = std::move(section);
    entry.meta.name = std::move(name);
    entries_.push_back(std::move(entry));
    return entries_.size() - 1;
}

tl::expected<CliParseResult, ConfigDiagnostic> ConfigSchema::ParseArgv(
    int argc, char* argv[]) const {
    CliParseResult result;
    if (argc <= 0 || argv == nullptr) {
        return result;
    }
    result.remaining_argv.reserve(static_cast<size_t>(argc));
    result.remaining_argv.push_back(argv[0]);

    std::map<std::string, CliFlagSpec, std::less<>> flag_index;
    for (const auto& entry : entries_) {
        for (const auto& spec : entry.cli_flags) {
            flag_index.emplace(spec.name, spec);
        }
    }

    for (int i = 1; i < argc; ++i) {
        const std::string_view arg = argv[i];
        if (arg == "--") {
            for (int j = i; j < argc; ++j) {
                result.remaining_argv.push_back(argv[j]);
            }
            break;
        }
        if (arg == "--help" || arg == "-help" || arg == "-h" ||
            arg == "--helpshort" || arg == "-helpshort") {
            result.help_requested = true;
            result.remaining_argv.push_back(argv[i]);
            continue;
        }
        if (arg.size() < 2 || arg[0] != '-' || arg.starts_with("---")) {
            result.remaining_argv.push_back(argv[i]);
            continue;
        }

        const std::string_view body =
            arg.starts_with("--") ? arg.substr(2) : arg.substr(1);
        const size_t eq_pos = body.find('=');
        const bool has_eq = eq_pos != std::string_view::npos;
        const std::string_view raw_name =
            has_eq ? body.substr(0, eq_pos) : body;
        const std::string_view eq_val =
            has_eq ? body.substr(eq_pos + 1) : std::string_view{};

        std::string norm_name(raw_name);
        for (char& ch : norm_name) {
            if (ch == '-') ch = '_';
        }

        auto it = flag_index.find(norm_name);
        if (it == flag_index.end() && norm_name.size() > 2 &&
            norm_name.starts_with("no")) {
            auto neg_it = flag_index.find(norm_name.substr(2));
            if (neg_it != flag_index.end() &&
                neg_it->second.kind == CliValueKind::kBool) {
                if (has_eq) {
                    return ConfigFail(
                        neg_it->second.name,
                        "Unexpected value for negated boolean flag --" +
                            norm_name);
                }
                result.flags.Set(neg_it->second.name, false);
                continue;
            }
        }

        if (it == flag_index.end()) {
            result.remaining_argv.push_back(argv[i]);
            continue;
        }

        const CliFlagSpec& spec = it->second;
        if (spec.kind == CliValueKind::kBool) {
            if (!has_eq) {
                result.flags.Set(spec.name, true);
                continue;
            }
            if (auto r = config_detail::ParseAndStoreCliValue(spec, eq_val,
                                                              result.flags);
                !r) {
                return tl::make_unexpected(r.error());
            }
            continue;
        }

        std::string_view raw_val;
        if (has_eq) {
            raw_val = eq_val;
        } else {
            if (i + 1 >= argc) {
                return ConfigFail(spec.name,
                                  "Missing value for --" + spec.name);
            }
            raw_val = argv[++i];
        }
        if (auto r = config_detail::ParseAndStoreCliValue(spec, raw_val,
                                                          result.flags);
            !r) {
            return tl::make_unexpected(r.error());
        }
    }
    return result;
}

tl::expected<void, ConfigDiagnostic> ConfigSchema::Resolve(
    const ConfigSourceContext& ctx, ConfigOriginMap& origins,
    std::vector<ConfigDiagnostic>& warnings) const {
    for (const auto& entry : entries_) {
        if (entry.resolve) {
            if (auto r = entry.resolve(ctx, origins, warnings); !r) {
                return r;
            }
        }
    }
    return {};
}

tl::expected<void, ConfigDiagnostic> ConfigSchema::Validate(
    ConfigOriginMap& origins, std::vector<ConfigDiagnostic>& warnings) const {
    for (const auto& entry : entries_) {
        if (entry.validate) {
            if (auto r = entry.validate(origins, warnings); !r) {
                return r;
            }
        }
    }
    return {};
}

std::string ConfigSchema::Format(const ConfigOriginMap& origins,
                                 std::string_view header) const {
    std::ostringstream oss;
    oss << header;

    std::string_view current_section;
    bool first_in_section = true;
    std::vector<std::string> non_default_origins;

    for (const auto& entry : entries_) {
        if (!entry.format) {
            continue;
        }
        const auto rendered = entry.format();
        if (!rendered.has_value()) {
            continue;
        }
        if (entry.meta.section != current_section) {
            current_section = entry.meta.section;
            oss << "\n  [" << current_section << "] ";
            first_in_section = true;
        }
        if (!first_in_section) {
            oss << ", ";
        }
        first_in_section = false;

        if (entry.raw_format) {
            oss << *rendered;
            continue;
        }
        oss << entry.meta.name << "=" << *rendered;
        if (entry.in_schema) {
            const auto it = origins.find(entry.meta.name);
            if (it != origins.end() &&
                (it->second.origin != ConfigOrigin::kDefault ||
                 !it->second.detail.empty())) {
                std::string summary =
                    entry.meta.name + "=" + ToString(it->second.origin);
                if (!it->second.detail.empty()) {
                    summary += ":" + it->second.detail;
                }
                non_default_origins.push_back(std::move(summary));
            }
        }
    }
    if (!non_default_origins.empty()) {
        oss << "\n  [origins] ";
        for (size_t i = 0; i < non_default_origins.size(); ++i) {
            if (i > 0) oss << ", ";
            oss << non_default_origins[i];
        }
    }
    return oss.str();
}

std::string ConfigSchema::FormatHelp(std::string_view header,
                                     std::string_view footer) const {
    std::ostringstream oss;
    oss << header;

    std::string_view current_section;
    for (const auto& entry : entries_) {
        if (!entry.in_schema) {
            continue;
        }
        if (entry.meta.section != current_section) {
            current_section = entry.meta.section;
            oss << "\n[" << current_section << "]\n";
        }
        oss << "  ";
        if (!entry.meta.cli_flag.empty()) {
            oss << entry.meta.cli_flag;
            if (!entry.cli_flags.empty()) {
                oss << " <" << ToString(entry.cli_flags.front().kind) << ">";
            }
        } else {
            oss << entry.meta.name << " (env-only)";
        }
        if (entry.format && !entry.raw_format) {
            if (auto def = entry.format(); def.has_value() && !def->empty()) {
                oss << " (default: " << *def << ")";
            }
        }
        if (!entry.meta.constraints.empty()) {
            oss << " [" << entry.meta.constraints << "]";
        }
        if (!entry.meta.env_vars.empty()) {
            oss << " [env: " << entry.meta.env_vars << "]";
        }
        if (!entry.meta.legacy_aliases.empty()) {
            oss << " [legacy: " << entry.meta.legacy_aliases << "]";
        }
        oss << "\n";
        if (!entry.meta.help.empty()) {
            oss << "      " << entry.meta.help << "\n";
        }
    }
    if (!footer.empty()) {
        oss << "\n" << footer;
    }
    return oss.str();
}

std::vector<ConfigOptionMeta> ConfigSchema::Metadata() const {
    std::vector<ConfigOptionMeta> out;
    out.reserve(entries_.size());
    for (const auto& entry : entries_) {
        if (entry.in_schema) {
            out.push_back(entry.meta);
        }
    }
    return out;
}

}  // namespace mooncake
