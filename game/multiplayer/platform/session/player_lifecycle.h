#pragma once

#include <cstdint>

#include "game/multiplayer/platform/core/sequence.h"

namespace multiplayer::platform {

struct PlayerLifecycleState {
  uint32_t generation = 0;
  bool active = false;
};

enum class LifecycleUpdateResult : uint8_t {
  INVALID,
  STALE,
  UNCHANGED,
  APPLIED,
};

inline LifecycleUpdateResult apply_player_lifecycle_update(PlayerLifecycleState& state,
                                                             const uint32_t generation,
                                                             const bool active) {
  if (generation == 0)
    return LifecycleUpdateResult::INVALID;
  if (state.generation != 0 && generation != state.generation &&
      !sequence_is_newer(generation, state.generation))
    return LifecycleUpdateResult::STALE;
  if (state.generation == generation && state.active == active)
    return LifecycleUpdateResult::UNCHANGED;
  state = {.generation = generation, .active = active};
  return LifecycleUpdateResult::APPLIED;
}

inline bool player_lifecycle_matches(const PlayerLifecycleState& state,
                                     const uint32_t generation) {
  return generation != 0 && state.active && state.generation == generation;
}

}  // namespace multiplayer::platform
