#include "client/data_manager/movement.h"

#include <string>

namespace mooncake {

const char* ToString(MovementKind kind) {
    switch (kind) {
        case MovementKind::REPLICATE:
            return "replicate";
        case MovementKind::MIGRATE:
            return "migrate";
    }
    return "unknown";
}

const char* ToString(MovementPriority priority) {
    switch (priority) {
        case MovementPriority::FOREGROUND:
            return "foreground";
        case MovementPriority::BACKGROUND:
            return "background";
    }
    return "unknown";
}

size_t MovementRouteHash::operator()(
    const MovementRoute& route) const noexcept {
    size_t seed = static_cast<size_t>(route.kind);
    boost::hash_combine(seed, boost::hash<UUID>{}(route.source_tiler));
    boost::hash_combine(seed, boost::hash<UUID>{}(route.destination_tiler));
    boost::hash_combine(seed, static_cast<size_t>(route.source_domain));
    boost::hash_combine(seed, static_cast<size_t>(route.destination_domain));
    return seed;
}

std::string ToLabel(const MovementRoute& route) {
    // Tiler ids rather than keys: a route label is a metric dimension, and its
    // cardinality has to stay bounded by the topology.
    std::string label = ToString(route.kind);
    label += ':';
    label += std::to_string(route.source_tiler.first);
    label += '_';
    label += std::to_string(route.source_tiler.second);
    label += "->";
    label += std::to_string(route.destination_tiler.first);
    label += '_';
    label += std::to_string(route.destination_tiler.second);
    label += ':';
    label += ToString(route.source_domain);
    label += "->";
    label += ToString(route.destination_domain);
    return label;
}

}  // namespace mooncake
