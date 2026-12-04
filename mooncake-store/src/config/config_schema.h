#pragma once

#include <cmath>
#include <concepts>
#include <cstdint>
#include <functional>
#include <initializer_list>
#include <limits>
#include <map>
#include <optional>
#include <span>
#include <sstream>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include <ylt/util/tl/expected.hpp>

namespace mooncake {

class DefaultConfig;
class Environ;

// Where a resolved startup configuration value came from.
enum class ConfigOrigin {
    kDefault,     // Built-in default value
    kFile,        // Loaded from config file (YAML/JSON)
    kCli,         // Explicitly passed via CLI flag
    kEnv,         // Loaded from an environment variable
    kDerived,     // Derived from another setting or host runtime
    kNormalized,  // Clamped or overridden by a compatibility/safety rule
};

const char* ToString(ConfigOrigin origin);

enum class CliValueKind {
    kBool,
    kInt32,
    kUInt32,
    kInt64,
    kUInt64,
    kDouble,
    kString,
};

const char* ToString(CliValueKind kind);

struct CliFlagSpec {
    std::string name;
    CliValueKind kind = CliValueKind::kString;
    bool deprecated = false;
};

struct ConfigProvenance {
    ConfigOrigin origin = ConfigOrigin::kDefault;
    std::string detail;
};

struct ConfigDiagnostic {
    std::string path;
    std::string message;
};

using ConfigOriginMap = std::map<std::string, ConfigProvenance>;

inline tl::unexpected<ConfigDiagnostic> ConfigFail(std::string path,
                                                   std::string message) {
    return tl::make_unexpected(
        ConfigDiagnostic{std::move(path), std::move(message)});
}

inline void ConfigWarn(std::vector<ConfigDiagnostic>& warnings,
                       std::string path, std::string message) {
    warnings.push_back(ConfigDiagnostic{std::move(path), std::move(message)});
}

void SetConfigOrigin(ConfigOriginMap& origins, std::string key,
                     ConfigOrigin origin, std::string detail = {});

// Self-describing metadata projected from declared options.
struct ConfigOptionMeta {
    std::string section;
    std::string name;
    std::string file_key;
    std::string cli_flag;
    std::string env_vars;
    std::string legacy_aliases;
    std::string constraints;
    std::string help;
};

using CliFlagValue = std::variant<bool, int32_t, uint32_t, int64_t, uint64_t,
                                  double, std::string>;

class CliFlagMap {
   public:
    void Set(std::string name, bool value);
    void Set(std::string name, double value);
    void Set(std::string name, std::string value);
    void Set(std::string name, const char* value);

    template <std::integral T>
        requires(!std::same_as<T, bool>)
    void Set(std::string name, T value) {
        if constexpr (std::is_signed_v<T>) {
            using Stored = std::conditional_t<sizeof(T) <= 4, int32_t, int64_t>;
            SetInt(std::move(name), static_cast<Stored>(value));
        } else {
            using Stored =
                std::conditional_t<sizeof(T) <= 4, uint32_t, uint64_t>;
            SetInt(std::move(name), static_cast<Stored>(value));
        }
    }

    const CliFlagValue* Find(std::string_view name) const;

    template <typename T>
    tl::expected<std::optional<T>, ConfigDiagnostic> GetAs(
        std::string_view flag_name, std::string_view diag_path) const {
        const CliFlagValue* raw = Find(flag_name);
        if (raw == nullptr) {
            return std::optional<T>{};
        }
        return std::visit(
            [&](const auto& val)
                -> tl::expected<std::optional<T>, ConfigDiagnostic> {
                using V = std::decay_t<decltype(val)>;
                if constexpr (std::is_same_v<T, bool>) {
                    if constexpr (std::is_same_v<V, bool>) {
                        return std::optional<T>{val};
                    }
                } else if constexpr (std::is_same_v<T, std::string>) {
                    if constexpr (std::is_same_v<V, std::string>) {
                        return std::optional<T>{val};
                    }
                } else if constexpr (std::is_same_v<T, double>) {
                    if constexpr (std::is_arithmetic_v<V> &&
                                  !std::is_same_v<V, bool>) {
                        return std::optional<T>{static_cast<double>(val)};
                    }
                } else if constexpr (std::is_integral_v<T> &&
                                     !std::same_as<T, bool>) {
                    if constexpr (std::is_integral_v<V> &&
                                  !std::same_as<V, bool>) {
                        if (!std::in_range<T>(val)) {
                            return ConfigFail(std::string(diag_path),
                                              std::string(diag_path) +
                                                  " value out of range: " +
                                                  std::to_string(val));
                        }
                        return std::optional<T>{static_cast<T>(val)};
                    }
                }
                return ConfigFail(
                    std::string(diag_path),
                    "Type mismatch for CLI flag --" + std::string(flag_name));
            },
            *raw);
    }

   private:
    void SetInt(std::string name, int32_t v);
    void SetInt(std::string name, uint32_t v);
    void SetInt(std::string name, int64_t v);
    void SetInt(std::string name, uint64_t v);

    std::map<std::string, CliFlagValue, std::less<>> values_;
};

struct CliParseResult {
    CliFlagMap flags;
    std::vector<char*> remaining_argv;
    bool help_requested = false;
};

struct ConfigSourceContext {
    const DefaultConfig* file = nullptr;
    const CliFlagMap* cli = nullptr;
    const Environ* env = nullptr;
};

// RFC 3986 authority-scoped URI credential redaction.
std::string RedactSingleUriCredentials(std::string_view input);
std::string RedactUriListCredentials(std::string_view input);

template <typename EnumT>
struct EnumChoice {
    std::string_view name;
    EnumT value;
};

namespace config_detail {

void AppendJoined(std::string& dst, std::string_view part,
                  std::string_view sep = ", ");

// Non-template file / CLI / env helpers implemented in config_schema.cpp so
// config_schema.h stays lightweight (no yaml-cpp/jsoncpp header dependency).
tl::expected<bool, ConfigDiagnostic> ReadFileBool(const DefaultConfig* file,
                                                  const std::string& key,
                                                  bool& out);
tl::expected<bool, ConfigDiagnostic> ReadFileInt32(const DefaultConfig* file,
                                                   const std::string& key,
                                                   int32_t& out);
tl::expected<bool, ConfigDiagnostic> ReadFileUInt32(const DefaultConfig* file,
                                                    const std::string& key,
                                                    uint32_t& out);
tl::expected<bool, ConfigDiagnostic> ReadFileInt64(const DefaultConfig* file,
                                                   const std::string& key,
                                                   int64_t& out);
tl::expected<bool, ConfigDiagnostic> ReadFileUInt64(const DefaultConfig* file,
                                                    const std::string& key,
                                                    uint64_t& out,
                                                    bool duration_ms);
tl::expected<bool, ConfigDiagnostic> ReadFileDouble(const DefaultConfig* file,
                                                    const std::string& key,
                                                    double& out);
tl::expected<bool, ConfigDiagnostic> ReadFileString(const DefaultConfig* file,
                                                    const std::string& key,
                                                    std::string& out);
tl::expected<bool, ConfigDiagnostic> ReadCliDurationMs(
    const CliFlagMap* cli, const std::string& flag,
    const std::string& diag_path, uint64_t& out);
std::optional<std::string> ReadNonEmptyEnv(const Environ* env,
                                           const std::string& var);

template <typename T>
constexpr CliValueKind DefaultCliKind() {
    if constexpr (std::is_same_v<T, bool>) {
        return CliValueKind::kBool;
    } else if constexpr (std::is_same_v<T, double>) {
        return CliValueKind::kDouble;
    } else if constexpr (std::is_same_v<T, std::string>) {
        return CliValueKind::kString;
    } else if constexpr (std::is_signed_v<T> && sizeof(T) <= 4) {
        return CliValueKind::kInt32;
    } else if constexpr (std::is_unsigned_v<T> && sizeof(T) <= 4) {
        return CliValueKind::kUInt32;
    } else if constexpr (std::is_signed_v<T>) {
        return CliValueKind::kInt64;
    } else {
        return CliValueKind::kUInt64;
    }
}

template <typename T>
std::string FormatScalar(const T& value) {
    if constexpr (std::is_same_v<T, std::string>) {
        return value;
    } else if constexpr (std::is_same_v<T, bool>) {
        return value ? "true" : "false";
    } else {
        std::ostringstream oss;
        oss << value;
        return oss.str();
    }
}

template <typename T>
tl::expected<bool, ConfigDiagnostic> ReadFileTyped(const DefaultConfig* file,
                                                   const std::string& key,
                                                   T& out,
                                                   bool duration_ms = false) {
    if constexpr (std::is_same_v<T, bool>) {
        return ReadFileBool(file, key, out);
    } else if constexpr (std::is_same_v<T, double>) {
        return ReadFileDouble(file, key, out);
    } else if constexpr (std::is_same_v<T, std::string>) {
        return ReadFileString(file, key, out);
    } else if constexpr (std::is_signed_v<T> && sizeof(T) == 4) {
        int32_t v = static_cast<int32_t>(out);
        auto r = ReadFileInt32(file, key, v);
        if (r && *r) out = static_cast<T>(v);
        return r;
    } else if constexpr (std::is_unsigned_v<T> && sizeof(T) == 4) {
        uint32_t v = static_cast<uint32_t>(out);
        auto r = ReadFileUInt32(file, key, v);
        if (r && *r) out = static_cast<T>(v);
        return r;
    } else if constexpr (std::is_signed_v<T> && sizeof(T) == 8) {
        int64_t v = static_cast<int64_t>(out);
        auto r = ReadFileInt64(file, key, v);
        if (r && *r) out = static_cast<T>(v);
        return r;
    } else {
        uint64_t v = static_cast<uint64_t>(out);
        auto r = ReadFileUInt64(file, key, v, duration_ms);
        if (r && *r) out = static_cast<T>(v);
        return r;
    }
}

}  // namespace config_detail

struct ConfigEntry {
    ConfigOptionMeta meta;
    std::vector<CliFlagSpec> cli_flags;
    bool in_schema = true;
    bool raw_format = false;

    using ResolveFn = std::function<tl::expected<void, ConfigDiagnostic>(
        const ConfigSourceContext&, ConfigOriginMap&,
        std::vector<ConfigDiagnostic>&)>;
    using ValidateFn = std::function<tl::expected<void, ConfigDiagnostic>(
        ConfigOriginMap&, std::vector<ConfigDiagnostic>&)>;
    using FormatFn = std::function<std::optional<std::string>()>;

    ResolveFn resolve;
    ValidateFn validate;
    FormatFn format;
};

// Lightweight non-template configuration schema and capability assembler.
// Domain configs declare their own fields, sources, constraints, and help text
// into a ConfigSchema; ParseArgv / Resolve / Validate / Format / FormatHelp
// compose those capabilities uniformly.
class ConfigSchema {
   public:
    class Section;

    template <typename T>
    class OptionHandle;

    template <typename EnumT>
    class EnumHandle;

    class CustomHandle;

    Section SectionScope(std::string section);

    tl::expected<CliParseResult, ConfigDiagnostic> ParseArgv(
        int argc, char* argv[]) const;
    tl::expected<void, ConfigDiagnostic> Resolve(
        const ConfigSourceContext& ctx, ConfigOriginMap& origins,
        std::vector<ConfigDiagnostic>& warnings) const;
    tl::expected<void, ConfigDiagnostic> Validate(
        ConfigOriginMap& origins,
        std::vector<ConfigDiagnostic>& warnings) const;
    std::string Format(const ConfigOriginMap& origins,
                       std::string_view header) const;
    std::string FormatHelp(std::string_view header,
                           std::string_view footer = {}) const;
    std::vector<ConfigOptionMeta> Metadata() const;

   private:
    size_t AddEntry(std::string section, std::string name);
    ConfigEntry& EntryAt(size_t index) { return entries_[index]; }

    std::vector<ConfigEntry> entries_;
};

template <typename T>
class ConfigSchema::OptionHandle {
   public:
    OptionHandle(ConfigSchema& schema, size_t index, T& field)
        : schema_(schema), index_(index), field_(field) {}
    OptionHandle(const OptionHandle&) = delete;
    OptionHandle& operator=(const OptionHandle&) = delete;

    ~OptionHandle() { Finalize(); }

    // --- Sources ---
    OptionHandle& File(std::string key = {}) {
        file_key_ = key.empty() ? Entry().meta.name : std::move(key);
        Entry().meta.file_key = file_key_;
        return *this;
    }
    OptionHandle& LegacyFile(std::string key) {
        config_detail::AppendJoined(Entry().meta.legacy_aliases,
                                    key + " (file)");
        legacy_file_key_ = std::move(key);
        return *this;
    }
    OptionHandle& Cli(std::string flag = {}) {
        cli_flag_ = flag.empty() ? Entry().meta.name : std::move(flag);
        Entry().meta.cli_flag = "--" + cli_flag_;
        return *this;
    }
    OptionHandle& CliType(CliValueKind kind) {
        cli_kind_override_ = kind;
        return *this;
    }
    OptionHandle& LegacyCli(std::string flag,
                            std::optional<CliValueKind> kind = std::nullopt) {
        config_detail::AppendJoined(Entry().meta.legacy_aliases,
                                    "--" + flag + " (cli)");
        Entry().cli_flags.push_back(CliFlagSpec{
            std::move(flag),
            kind.value_or(config_detail::DefaultCliKind<T>()),
            /*deprecated=*/true,
        });
        return *this;
    }
    OptionHandle& Env(std::string env_var)
        requires std::same_as<T, std::string>
    {
        env_var_ = std::move(env_var);
        config_detail::AppendJoined(Entry().meta.env_vars, env_var_);
        return *this;
    }
    OptionHandle& DurationMs()
        requires std::same_as<T, uint64_t>
    {
        duration_ms_ = true;
        config_detail::AppendJoined(Entry().meta.constraints,
                                    "duration (ms/s/m/h)");
        return *this;
    }
    OptionHandle& CustomResolve(ConfigEntry::ResolveFn fn) {
        custom_resolve_ = std::move(fn);
        return *this;
    }
    OptionHandle& NoAutoResolve() {
        auto_resolve_ = false;
        return *this;
    }
    OptionHandle& Help(std::string text) {
        Entry().meta.help = std::move(text);
        return *this;
    }

    // --- Constraints & normalizers ---
    OptionHandle& Ratio()
        requires std::same_as<T, double>
    {
        return AddRule("ratio [0.0, 1.0]",
                       [](const std::string& name, double& v, ConfigOriginMap&,
                          std::vector<ConfigDiagnostic>&)
                           -> tl::expected<void, ConfigDiagnostic> {
                           if (!std::isfinite(v) || v < 0.0 || v > 1.0) {
                               return ConfigFail(
                                   name, name + " must be between 0.0 and 1.0");
                           }
                           return {};
                       });
    }
    OptionHandle& FinitePositive()
        requires std::same_as<T, double>
    {
        return AddRule("finite > 0",
                       [](const std::string& name, double& v, ConfigOriginMap&,
                          std::vector<ConfigDiagnostic>&)
                           -> tl::expected<void, ConfigDiagnostic> {
                           if (!std::isfinite(v) || v <= 0.0) {
                               return ConfigFail(name, name + " must be > 0");
                           }
                           return {};
                       });
    }
    OptionHandle& Range(T lo, T hi)
        requires(std::is_arithmetic_v<T> && !std::same_as<T, bool>)
    {
        return AddRule(
            "range [" + config_detail::FormatScalar(lo) + ", " +
                config_detail::FormatScalar(hi) + "]",
            [lo, hi](const std::string& name, T& v, ConfigOriginMap&,
                     std::vector<ConfigDiagnostic>&)
                -> tl::expected<void, ConfigDiagnostic> {
                if (v < lo || v > hi) {
                    return ConfigFail(
                        name, name + " must be in [" +
                                  config_detail::FormatScalar(lo) + ", " +
                                  config_detail::FormatScalar(hi) + "], got " +
                                  config_detail::FormatScalar(v));
                }
                return {};
            });
    }
    OptionHandle& Port()
        requires(std::integral<T> && !std::same_as<T, bool>)
    {
        return AddRule(
            "port [0, 65535]",
            [](const std::string& name, T& v, ConfigOriginMap&,
               std::vector<ConfigDiagnostic>&)
                -> tl::expected<void, ConfigDiagnostic> {
                constexpr auto kMax =
                    static_cast<T>(std::numeric_limits<uint16_t>::max());
                if ((std::is_signed_v<T> && v < 0) || v > kMax) {
                    return ConfigFail(name,
                                      name + " must be in the range 0..65535");
                }
                return {};
            });
    }
    OptionHandle& Positive()
        requires(std::is_arithmetic_v<T> && !std::same_as<T, bool>)
    {
        return AddRule("> 0",
                       [](const std::string& name, T& v, ConfigOriginMap&,
                          std::vector<ConfigDiagnostic>&)
                           -> tl::expected<void, ConfigDiagnostic> {
                           if (v <= static_cast<T>(0)) {
                               return ConfigFail(name,
                                                 name + " must be positive");
                           }
                           return {};
                       });
    }
    OptionHandle& NonNegative()
        requires(std::is_signed_v<T> && !std::same_as<T, bool>)
    {
        return AddRule(">= 0",
                       [](const std::string& name, T& v, ConfigOriginMap&,
                          std::vector<ConfigDiagnostic>&)
                           -> tl::expected<void, ConfigDiagnostic> {
                           if (v < static_cast<T>(0)) {
                               return ConfigFail(
                                   name, name + " must not be negative");
                           }
                           return {};
                       });
    }
    OptionHandle& Clamp(T lo, T hi, std::string upper_hint = {})
        requires(std::is_arithmetic_v<T> && !std::same_as<T, bool>)
    {
        return AddRule(
            "clamp [" + config_detail::FormatScalar(lo) + ", " +
                config_detail::FormatScalar(hi) + "]",
            [lo, hi, upper_hint = std::move(upper_hint)](
                const std::string& name, T& v, ConfigOriginMap& origins,
                std::vector<ConfigDiagnostic>& warnings)
                -> tl::expected<void, ConfigDiagnostic> {
                if (v < lo) {
                    ConfigWarn(warnings, name,
                               name + "=" + config_detail::FormatScalar(v) +
                                   "; clamping to " +
                                   config_detail::FormatScalar(lo));
                    v = lo;
                    SetConfigOrigin(origins, name, ConfigOrigin::kNormalized,
                                    "clamped");
                } else if (v > hi) {
                    std::string msg =
                        name + "=" + config_detail::FormatScalar(v);
                    if (!upper_hint.empty()) {
                        msg += " " + upper_hint + ". Clamping to " +
                               config_detail::FormatScalar(hi) +
                               ". Lower the configured value to silence this "
                               "warning.";
                    } else {
                        msg +=
                            "; clamping to " + config_detail::FormatScalar(hi);
                    }
                    ConfigWarn(warnings, name, std::move(msg));
                    v = hi;
                    SetConfigOrigin(origins, name, ConfigOrigin::kNormalized,
                                    "clamped");
                }
                return {};
            });
    }
    OptionHandle& ClampMin(T lo)
        requires(std::is_arithmetic_v<T> && !std::same_as<T, bool>)
    {
        return AddRule(
            "clamp >= " + config_detail::FormatScalar(lo),
            [lo](const std::string& name, T& v, ConfigOriginMap& origins,
                 std::vector<ConfigDiagnostic>& warnings)
                -> tl::expected<void, ConfigDiagnostic> {
                if (v < lo) {
                    ConfigWarn(warnings, name,
                               name + "=" + config_detail::FormatScalar(v) +
                                   "; clamping to " +
                                   config_detail::FormatScalar(lo));
                    v = lo;
                    SetConfigOrigin(origins, name, ConfigOrigin::kNormalized,
                                    "clamped");
                }
                return {};
            });
    }
    OptionHandle& OneOf(std::initializer_list<std::string_view> allowed)
        requires std::same_as<T, std::string>
    {
        std::vector<std::string> choices;
        std::string list;
        for (const auto item : allowed) {
            choices.emplace_back(item);
            config_detail::AppendJoined(list, item);
        }
        std::string desc = "one_of {" + list + "}";
        return AddRule(std::move(desc),
                       [choices = std::move(choices), list = std::move(list)](
                           const std::string& name, std::string& v,
                           ConfigOriginMap&, std::vector<ConfigDiagnostic>&)
                           -> tl::expected<void, ConfigDiagnostic> {
                           for (const auto& c : choices) {
                               if (v == c) return {};
                           }
                           return ConfigFail(name,
                                             "Invalid " + name + ": '" + v +
                                                 "', must be one of: " + list);
                       });
    }
    OptionHandle& Check(std::function<std::optional<std::string>(const T&)> fn,
                        std::string desc = "custom") {
        return AddRule(std::move(desc),
                       [fn = std::move(fn)](const std::string& name, T& v,
                                            ConfigOriginMap&,
                                            std::vector<ConfigDiagnostic>&)
                           -> tl::expected<void, ConfigDiagnostic> {
                           if (auto err = fn(v)) {
                               return ConfigFail(name, std::move(*err));
                           }
                           return {};
                       });
    }

    // --- Presentation ---
    OptionHandle& RedactUriList()
        requires std::same_as<T, std::string>
    {
        T* ptr = &field_;
        custom_format_ = [ptr]() -> std::optional<std::string> {
            return RedactUriListCredentials(*ptr);
        };
        return *this;
    }
    OptionHandle& FormatWith(ConfigEntry::FormatFn fn) {
        custom_format_ = std::move(fn);
        return *this;
    }
    OptionHandle& Hidden() {
        hidden_ = true;
        return *this;
    }

   private:
    using RuleFn = std::function<tl::expected<void, ConfigDiagnostic>(
        const std::string&, T&, ConfigOriginMap&,
        std::vector<ConfigDiagnostic>&)>;

    ConfigEntry& Entry() { return schema_.EntryAt(index_); }

    OptionHandle& AddRule(std::string desc, RuleFn fn) {
        config_detail::AppendJoined(Entry().meta.constraints, desc);
        rules_.push_back(std::move(fn));
        return *this;
    }

    void Finalize() {
        ConfigEntry& entry = Entry();
        if (!cli_flag_.empty()) {
            const CliValueKind kind =
                duration_ms_ ? CliValueKind::kString
                             : cli_kind_override_.value_or(
                                   config_detail::DefaultCliKind<T>());
            entry.cli_flags.insert(
                entry.cli_flags.begin(),
                CliFlagSpec{cli_flag_, kind, /*deprecated=*/false});
        }

        T* ptr = &field_;
        const std::string name = entry.meta.name;

        if (custom_resolve_) {
            entry.resolve = std::move(custom_resolve_);
        } else if (auto_resolve_) {
            entry.resolve =
                [ptr, name, file_key = file_key_,
                 legacy_file_key = legacy_file_key_, cli_flag = cli_flag_,
                 env_var = env_var_, duration_ms = duration_ms_](
                    const ConfigSourceContext& ctx, ConfigOriginMap& origins,
                    std::vector<ConfigDiagnostic>&)
                -> tl::expected<void, ConfigDiagnostic> {
                if (!legacy_file_key.empty()) {
                    auto r = config_detail::ReadFileTyped(
                        ctx.file, legacy_file_key, *ptr, duration_ms);
                    if (!r) return tl::make_unexpected(r.error());
                    if (*r) {
                        SetConfigOrigin(origins, name, ConfigOrigin::kFile,
                                        legacy_file_key);
                    }
                }
                if (!file_key.empty()) {
                    auto r = config_detail::ReadFileTyped(ctx.file, file_key,
                                                          *ptr, duration_ms);
                    if (!r) return tl::make_unexpected(r.error());
                    if (*r) SetConfigOrigin(origins, name, ConfigOrigin::kFile);
                }
                if (!cli_flag.empty() && ctx.cli != nullptr) {
                    if constexpr (std::is_same_v<T, uint64_t>) {
                        if (duration_ms) {
                            auto r = config_detail::ReadCliDurationMs(
                                ctx.cli, cli_flag, name, *ptr);
                            if (!r) return tl::make_unexpected(r.error());
                            if (*r) {
                                SetConfigOrigin(origins, name,
                                                ConfigOrigin::kCli);
                            }
                        } else {
                            auto r = ctx.cli->GetAs<T>(cli_flag, name);
                            if (!r) return tl::make_unexpected(r.error());
                            if (r->has_value()) {
                                *ptr = std::move(**r);
                                SetConfigOrigin(origins, name,
                                                ConfigOrigin::kCli);
                            }
                        }
                    } else {
                        auto r = ctx.cli->GetAs<T>(cli_flag, name);
                        if (!r) return tl::make_unexpected(r.error());
                        if (r->has_value()) {
                            *ptr = std::move(**r);
                            SetConfigOrigin(origins, name, ConfigOrigin::kCli);
                        }
                    }
                }
                if constexpr (std::is_same_v<T, std::string>) {
                    if (!env_var.empty() && ptr->empty()) {
                        if (auto v = config_detail::ReadNonEmptyEnv(ctx.env,
                                                                    env_var)) {
                            *ptr = std::move(*v);
                            SetConfigOrigin(origins, name, ConfigOrigin::kEnv,
                                            env_var);
                        }
                    }
                }
                return {};
            };
        }

        if (!rules_.empty()) {
            entry.validate = [ptr, name, rules = std::move(rules_)](
                                 ConfigOriginMap& origins,
                                 std::vector<ConfigDiagnostic>& warnings)
                -> tl::expected<void, ConfigDiagnostic> {
                for (const auto& rule : rules) {
                    if (auto r = rule(name, *ptr, origins, warnings); !r) {
                        return r;
                    }
                }
                return {};
            };
        }

        if (hidden_) {
            entry.format = nullptr;
        } else if (custom_format_) {
            entry.format = std::move(custom_format_);
        } else {
            entry.format = [ptr]() -> std::optional<std::string> {
                return config_detail::FormatScalar(*ptr);
            };
        }
    }

    ConfigSchema& schema_;
    size_t index_;
    T& field_;
    std::string file_key_;
    std::string legacy_file_key_;
    std::string cli_flag_;
    std::optional<CliValueKind> cli_kind_override_;
    std::string env_var_;
    bool duration_ms_ = false;
    bool auto_resolve_ = true;
    bool hidden_ = false;
    ConfigEntry::ResolveFn custom_resolve_;
    ConfigEntry::FormatFn custom_format_;
    std::vector<RuleFn> rules_;
};

// Declarative string-backed enum option: parses string input from file/CLI
// directly into the typed enum field and formats the enum back to its name
// without storing a redundant string shadow field.
template <typename EnumT>
class ConfigSchema::EnumHandle {
   public:
    EnumHandle(ConfigSchema& schema, size_t index, EnumT& field,
               std::span<const EnumChoice<EnumT>> choices)
        : schema_(schema),
          index_(index),
          field_(field),
          choices_(choices.begin(), choices.end()) {}
    EnumHandle(const EnumHandle&) = delete;
    EnumHandle& operator=(const EnumHandle&) = delete;

    ~EnumHandle() { Finalize(); }

    EnumHandle& File(std::string key = {}) {
        file_key_ = key.empty() ? Entry().meta.name : std::move(key);
        Entry().meta.file_key = file_key_;
        return *this;
    }
    EnumHandle& Cli(std::string flag = {}) {
        cli_flag_ = flag.empty() ? Entry().meta.name : std::move(flag);
        Entry().meta.cli_flag = "--" + cli_flag_;
        return *this;
    }
    EnumHandle& Fallback(EnumT value) {
        fallback_ = value;
        return *this;
    }
    EnumHandle& Help(std::string text) {
        Entry().meta.help = std::move(text);
        return *this;
    }

   private:
    ConfigEntry& Entry() { return schema_.EntryAt(index_); }

    void Finalize() {
        ConfigEntry& entry = Entry();
        const std::string name = entry.meta.name;

        std::string list;
        std::string fallback_name;
        for (const auto& c : choices_) {
            config_detail::AppendJoined(list, c.name);
            if (fallback_.has_value() && c.value == *fallback_) {
                fallback_name = std::string(c.name);
            }
        }
        std::string constraint = "one_of {" + list + "}";
        if (fallback_.has_value()) {
            constraint += " (fallback: " + fallback_name + ")";
        }
        config_detail::AppendJoined(entry.meta.constraints, constraint);

        if (!cli_flag_.empty()) {
            entry.cli_flags.push_back(
                CliFlagSpec{cli_flag_, CliValueKind::kString, false});
        }

        EnumT* ptr = &field_;
        auto choices = choices_;
        entry.resolve =
            [ptr, name, choices, list, fallback = fallback_, fallback_name,
             file_key = file_key_, cli_flag = cli_flag_](
                const ConfigSourceContext& ctx, ConfigOriginMap& origins,
                std::vector<ConfigDiagnostic>& warnings)
            -> tl::expected<void, ConfigDiagnostic> {
            std::optional<std::string> raw;
            ConfigOrigin origin = ConfigOrigin::kDefault;
            if (!file_key.empty()) {
                std::string file_val;
                auto r =
                    config_detail::ReadFileString(ctx.file, file_key, file_val);
                if (!r) return tl::make_unexpected(r.error());
                if (*r) {
                    raw = std::move(file_val);
                    origin = ConfigOrigin::kFile;
                }
            }
            if (!cli_flag.empty() && ctx.cli != nullptr) {
                auto r = ctx.cli->GetAs<std::string>(cli_flag, name);
                if (!r) return tl::make_unexpected(r.error());
                if (r->has_value()) {
                    raw = std::move(**r);
                    origin = ConfigOrigin::kCli;
                }
            }
            if (!raw.has_value()) {
                return {};
            }
            for (const auto& c : choices) {
                if (*raw == c.name) {
                    *ptr = c.value;
                    SetConfigOrigin(origins, name, origin);
                    return {};
                }
            }
            if (fallback.has_value()) {
                ConfigWarn(warnings, name,
                           "Unrecognized " + name + " value: '" + *raw +
                               "'. Defaulting to '" + fallback_name +
                               "'. Valid options are: " + list +
                               " (case-sensitive)");
                *ptr = *fallback;
                SetConfigOrigin(origins, name, ConfigOrigin::kNormalized,
                                "fallback_default");
                return {};
            }
            return ConfigFail(name, "Invalid " + name + ": '" + *raw +
                                        "', must be one of: " + list);
        };

        entry.format = [ptr, choices]() -> std::optional<std::string> {
            for (const auto& c : choices) {
                if (*ptr == c.value) {
                    return std::string(c.name);
                }
            }
            return std::string(choices.empty() ? "" : choices.front().name);
        };
    }

    ConfigSchema& schema_;
    size_t index_;
    EnumT& field_;
    std::vector<EnumChoice<EnumT>> choices_;
    std::string file_key_;
    std::string cli_flag_;
    std::optional<EnumT> fallback_;
};

class ConfigSchema::CustomHandle {
   public:
    CustomHandle(ConfigSchema& schema, size_t index)
        : schema_(schema), index_(index) {}

    CustomHandle& EnvSource(std::string env_vars) {
        config_detail::AppendJoined(Entry().meta.env_vars, env_vars);
        return *this;
    }
    CustomHandle& Help(std::string text) {
        Entry().meta.help = std::move(text);
        return *this;
    }
    CustomHandle& Resolve(ConfigEntry::ResolveFn fn) {
        Entry().resolve = std::move(fn);
        return *this;
    }
    CustomHandle& FormatWith(ConfigEntry::FormatFn fn) {
        Entry().format = std::move(fn);
        Entry().raw_format = false;
        return *this;
    }
    CustomHandle& RawFormatWith(ConfigEntry::FormatFn fn) {
        Entry().format = std::move(fn);
        Entry().raw_format = true;
        return *this;
    }
    CustomHandle& DisplayOnly() {
        Entry().in_schema = false;
        return *this;
    }

   private:
    ConfigEntry& Entry() { return schema_.EntryAt(index_); }
    ConfigSchema& schema_;
    size_t index_;
};

class ConfigSchema::Section {
   public:
    Section(ConfigSchema& schema, std::string section)
        : schema_(schema), section_(std::move(section)) {}

    template <typename T>
    OptionHandle<T> Option(std::string name, T& field) {
        return OptionHandle<T>(
            schema_, schema_.AddEntry(section_, std::move(name)), field);
    }

    template <typename EnumT, size_t N>
    EnumHandle<EnumT> Enum(std::string name, EnumT& field,
                           const EnumChoice<EnumT> (&choices)[N]) {
        return EnumHandle<EnumT>(
            schema_, schema_.AddEntry(section_, std::move(name)), field,
            std::span<const EnumChoice<EnumT>>(choices));
    }

    CustomHandle Custom(std::string name) {
        return CustomHandle(schema_,
                            schema_.AddEntry(section_, std::move(name)));
    }

   private:
    ConfigSchema& schema_;
    std::string section_;
};

}  // namespace mooncake
