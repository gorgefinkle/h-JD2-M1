#include "game/multiplayer/platform/session/session_controller.h"

#include <algorithm>
#include <ranges>

#include "common/log/log.h"

#include "game/external/steam/steam_client.h"
#include "game/multiplayer/platform/core/sequence.h"
#include "game/multiplayer/platform/discovery/discovery_service.h"
#include "game/multiplayer/platform/discovery/invite.h"
#include "game/multiplayer/platform/profile/profile_store.h"
#include "game/multiplayer/platform/protocol/message_frame.h"
#include "game/multiplayer/platform/session/connection_input.h"
#include "game/multiplayer/platform/session/packet_registry.h"

namespace multiplayer::platform {
namespace {
constexpr uint64_t kBootstrapRetryMs = 500;
constexpr uint64_t kGateTimeoutMs = 5000;
constexpr uint64_t kRejectionCloseDelayMs = 100;
constexpr size_t kMaximumPendingGates = 16;
constexpr size_t kMaximumRejectionThrottles = 128;
constexpr uint64_t kRejectionWindowMs = 60'000;
constexpr uint64_t kRejectionThrottleMs = 30'000;
constexpr uint8_t kRejectionsPerWindow = 5;
constexpr int kInvalidProtocolReason = 4;
constexpr uint64_t kControlBudgetRefillMs = 100;
constexpr uint64_t kPlayerPingPublishMs = 1000;
constexpr int kReliableSendFailureReason = 2005;
constexpr int kSessionCloseReasonBase = 1000;
constexpr int kSessionCloseReasonMaximum = kSessionCloseReasonBase + 255;

TransportLane gameplay_lane(const GameMessagePolicy& policy) {
  if (policy.delivery == Delivery::RELIABLE_ORDERED)
    return TransportLane::GAMEPLAY_RELIABLE;
  switch (policy.priority) {
    case MessagePriority::CRITICAL:
      return TransportLane::REALTIME_CRITICAL;
    case MessagePriority::BULK:
      return TransportLane::REALTIME_BULK;
    default:
      return TransportLane::REALTIME_NORMAL;
  }
}

bool gameplay_active(const SessionStatus status) {
  return status == SessionStatus::CONNECTING || status == SessionStatus::LOBBY ||
         status == SessionStatus::GAME_STARTING || status == SessionStatus::IN_GAME;
}

}  // namespace

SessionController::SessionController(GameAdapter& adapter)
    : adapter_(adapter), registry_(adapter.descriptor().maximum_players) {
  profiles_.resize(adapter.descriptor().maximum_players);
  adapter_.installed(*this);
}

SessionController::~SessionController() {
  disconnect();
}

bool SessionController::valid_character(const PlayerCharacter character) const {
  return std::ranges::find(adapter_.descriptor().supported_characters, character) !=
         adapter_.descriptor().supported_characters.end();
}

bool SessionController::valid_message_policies(const std::string_view action) const {
  const auto& descriptor = adapter_.descriptor();
  if (!validate_message_policies(adapter_.packets().policies(), descriptor.maximum_payload_bytes)) {
    lg::error("[MP-Session] {} rejected: the game message policy table is invalid.", action);
    return false;
  }
  return true;
}

bool SessionController::valid_game_identity(const std::string_view action) const {
  const auto& descriptor = adapter_.descriptor();
  if (descriptor.game_id.empty()) {
    lg::error("[MP-Session] {} rejected: game ID is empty.", action);
    return false;
  }
  if (descriptor.compatibility_identity.empty()) {
    lg::error("[MP-Session] {} rejected: compatibility identity is unavailable.", action);
    return false;
  }
  return true;
}

void SessionController::reset_adapter_session() {
  if (adapter_session_active_)
    adapter_.session_reset();
  adapter_session_active_ = false;
}

void SessionController::clear_countdown() {
  snapshot_.countdown_active = false;
  snapshot_.countdown_target_ms = 0;
}

uint32_t SessionController::next_bootstrap_generation() {
  if (++host_bootstrap_generation_ == 0)
    ++host_bootstrap_generation_;
  return host_bootstrap_generation_;
}

bool SessionController::validate_profile(PlayerProfile& profile,
                                         const PlayerSlot player_slot) const {
  if (player_slot >= adapter_.descriptor().maximum_players || !profile.player_id.valid() ||
      !valid_display_name(profile.display_name) || !valid_character(profile.character) ||
      profile.game_extension.size() > adapter_.descriptor().maximum_profile_extension_bytes) {
    return false;
  }
  for (const auto& existing : profiles_) {
    if (existing.player_slot == kInvalidPlayerSlot)
      continue;
    if ((existing.player_slot == player_slot) != (existing.player_id == profile.player_id))
      return false;
  }
  if (snapshot_.state.role == SessionRole::CLIENT &&
      player_slot == snapshot_.state.local_player_slot &&
      profile.player_id != local_profile_.player_id)
    return false;
  std::vector<uint8_t> canonical;
  if (!adapter_.validate_profile_extension(profile.game_extension, canonical) ||
      canonical.size() > adapter_.descriptor().maximum_profile_extension_bytes)
    return false;
  profile.player_slot = player_slot;
  profile.game_extension = std::move(canonical);
  return true;
}

bool SessionController::host(const ControllerHostConfig& config) {
  disconnect();
  const auto& descriptor = adapter_.descriptor();
  if (!valid_message_policies("Host"))
    return false;
  if (config.player_limit < 2 || config.player_limit > descriptor.maximum_players) {
    lg::error("[MP-Session] Host rejected: player limit {} is outside the supported range 2..{}.",
              config.player_limit, descriptor.maximum_players);
    return false;
  }
  if (config.room_code.size() != kMultiplayerRoomCodeLength) {
    lg::error("[MP-Session] Host rejected: room code length is {} instead of {}.",
              config.room_code.size(), kMultiplayerRoomCodeLength);
    return false;
  }
  if (!valid_game_identity("Host"))
    return false;
  local_profile_ = config.local_profile;
  if (!validate_profile(local_profile_, 0)) {
    lg::error("[MP-Session] Host rejected: local player profile is invalid.");
    return false;
  }
  local_profile_.steam_id = config.steam ? steam::local_steam_id() : 0;
  if (!transport_.host({.port = config.port, .steam = config.steam})) {
    lg::error("[MP-Session] Host transport setup failed.");
    return false;
  }
  registry_.configure(config.player_limit);
  room_code_ = config.room_code;
  snapshot_.state.role = SessionRole::HOST;
  snapshot_.state.status = SessionStatus::CONNECTING;
  snapshot_.state.local_player_slot = 0;
  snapshot_.state.host_player_slot = 0;
  snapshot_.state.player_limit = config.player_limit;
  profiles_.assign(config.player_limit, {});
  profiles_[0] = local_profile_;
  lifecycle_states_ = {};
  announced_lifecycle_generations_ = {};
  profile_generations_ = {};
  lifecycle_states_[0] = {.generation = 1, .active = true};
  announced_lifecycle_generations_[0] = 1;
  profile_generations_[0] = 1;
  adapter_.session_started(snapshot_.state);
  adapter_session_active_ = true;
  adapter_.player_profile_changed(local_profile_);
  update_snapshot({});
  lg::debug("[MP-Session] Hosting on UDP port {} for up to {} players.", local_port(),
            config.player_limit);
  return true;
}

bool SessionController::connect(const ControllerClientConfig& config) {
  disconnect();
  if (!valid_message_policies("Connect") || !valid_game_identity("Connect"))
    return false;
  if (config.room_code.size() != kMultiplayerRoomCodeLength) {
    lg::error("[MP-Session] Connect rejected: room code length is {} instead of {}.",
              config.room_code.size(), kMultiplayerRoomCodeLength);
    return false;
  }
  local_profile_ = config.local_profile;
  if (!local_profile_.player_id.valid())
    return false;
  if (!transport_.connect(
          {.endpoint = config.endpoint, .port = config.port, .steam_host = config.steam_host})) {
    lg::error("[MP-Session] Could not start a connection to the host.");
    return false;
  }
  room_code_ = config.room_code;
  snapshot_.state.role = SessionRole::CLIENT;
  snapshot_.state.status = SessionStatus::CONNECTING;
  update_snapshot({});
  return true;
}

void SessionController::disconnect(const int reason) {
  const auto close_reason = static_cast<uint8_t>(std::clamp(reason, 0, 255));
  if (snapshot_.state.role == SessionRole::HOST && snapshot_.state.status != SessionStatus::IDLE) {
    send_control({.kind = ControlKind::SESSION_CLOSE, .reason = close_reason},
                 Audience::everyone());
  }
  transport_.shutdown(
      snapshot_.state.role == SessionRole::HOST ? kSessionCloseReasonBase + close_reason : reason,
      snapshot_.state.role == SessionRole::HOST);
  cadence_.reset();
  pressure_.reset();
  registry_.reset();
  outbound_sequences_ = {};
  lifecycle_states_ = {};
  announced_lifecycle_generations_ = {};
  profile_generations_ = {};
  profiles_.assign(adapter_.descriptor().maximum_players, {});
  local_profile_ = {};
  pending_gates_.clear();
  pending_rejection_closes_.clear();
  rejection_throttles_.clear();
  banned_addresses_.clear();
  room_code_.clear();
  last_applied_bootstrap_ = 0;
  host_bootstrap_generation_ = 0;
  last_ping_publish_ms_ = 0;
  bootstrap_send_deferred_ = false;
  gameplay_send_observed_ = false;
  gameplay_receive_observed_ = false;
  gameplay_rejection_observed_ = false;
  snapshot_ = {};
  reset_adapter_session();
}

void SessionController::pump(const uint64_t now_ms) {
  last_pump_ms_ = now_ms;
  transport_.pump();
  pressure_.update(classify_network_pressure(transport_.aggregate_snapshot()), now_ms);
  TransportEvent event;
  while (transport_.poll_event(event))
    handle_event(std::move(event), now_ms);
  if (snapshot_.state.role == SessionRole::HOST) {
    std::vector<ConnectionId> expired;
    for (const auto& [connection, pending] : pending_gates_) {
      if (now_ms >= pending.deadline_ms)
        expired.push_back(connection);
    }
    for (const auto connection : expired)
      reject(connection, RejectionReason::GATE_TIMEOUT);
    std::vector<ConnectionId> rejected;
    for (const auto& [connection, deadline] : pending_rejection_closes_) {
      if (now_ms >= deadline)
        rejected.push_back(connection);
    }
    for (const auto connection : rejected) {
      transport_.close_connection(connection, kInvalidProtocolReason, "admission rejected");
      pending_rejection_closes_.erase(connection);
    }
  }
  if (snapshot_.state.role == SessionRole::HOST)
    send_pending_bootstraps(now_ms);
  auto connections = transport_.connection_snapshots();
  snapshot_.statistics = aggregate_connection_snapshots(connections);
  update_snapshot(std::move(connections));
  if (snapshot_.state.role == SessionRole::HOST &&
      now_ms - last_ping_publish_ms_ >= kPlayerPingPublishMs) {
    sample_player_pings();
    send_control({.kind = ControlKind::PLAYER_PINGS, .player_pings = snapshot_.player_pings},
                 Audience::everyone());
    last_ping_publish_ms_ = now_ms;
  }
}

void SessionController::handle_event(TransportEvent event, const uint64_t now_ms) {
  if (event.kind == TransportEventKind::CONNECTED)
    handle_connected(event, now_ms);
  else if (event.kind == TransportEventKind::MESSAGE) {
    if (registry_.find_connection(event.connection_id))
      handle_admitted_message(event);
    else
      handle_pending_message(event);
  } else if (snapshot_.state.role == SessionRole::HOST) {
    pending_gates_.erase(event.connection_id);
    pending_rejection_closes_.erase(event.connection_id);
    host_departure(
        event.connection_id, event.close_reason,
        event.timed_out ? PlayerDepartureReason::TIMED_OUT : PlayerDepartureReason::LEFT);
  } else {
    lg::debug("[MP-Session] Host connection closed (reason {}, detail '{}').", event.close_reason,
              event.detail);
    snapshot_.player_pings.clear();
    if (event.close_reason >= kSessionCloseReasonBase &&
        event.close_reason <= kSessionCloseReasonMaximum) {
      host_closed_session(static_cast<uint8_t>(event.close_reason - kSessionCloseReasonBase));
    } else if (snapshot_.state.status != SessionStatus::FAILED &&
               snapshot_.state.status != SessionStatus::HOST_LEFT) {
      snapshot_.state.status = SessionStatus::RECONNECTING;
      last_applied_bootstrap_ = 0;
      reset_adapter_session();
    }
  }
}

void SessionController::handle_connected(const TransportEvent& event, const uint64_t now_ms) {
  if (snapshot_.state.role == SessionRole::HOST) {
    lg::debug("[MP-Session] Incoming transport connection from {} (connection {}).",
              event.remote_address, event.connection_id);
    if (!rejection_throttles_.contains(event.remote_address) &&
        rejection_throttles_.size() >= kMaximumRejectionThrottles) {
      auto oldest = rejection_throttles_.begin();
      for (auto candidate = rejection_throttles_.begin(); candidate != rejection_throttles_.end();
           ++candidate) {
        if (candidate->second.blocked_until_ms < oldest->second.blocked_until_ms ||
            (candidate->second.blocked_until_ms == oldest->second.blocked_until_ms &&
             candidate->second.window_started_ms < oldest->second.window_started_ms)) {
          oldest = candidate;
        }
      }
      rejection_throttles_.erase(oldest);
    }
    const auto& throttle = rejection_throttles_[event.remote_address];
    pending_gates_[event.connection_id] = {.deadline_ms = now_ms + kGateTimeoutMs,
                                           .remote_address = event.remote_address,
                                           .steam_id = event.steam_id};
    if (throttle.blocked_until_ms > now_ms || pending_gates_.size() > kMaximumPendingGates) {
      reject(event.connection_id, RejectionReason::THROTTLED);
      return;
    }
  } else {
    lg::debug("[MP-Session] Transport connected to {} (connection {}); sending admission gate.",
              event.remote_address, event.connection_id);
    const auto& descriptor = adapter_.descriptor();
    const auto gate =
        encode_client_gate({.game_id = descriptor.game_id,
                            .compatibility_identity = descriptor.compatibility_identity,
                            .room_code = room_code_});
    if (gate.empty() ||
        !transport_.send(event.connection_id, gate, TransportLane::CONTROL_RELIABLE)) {
      transport_.close_connection(event.connection_id, kInvalidProtocolReason,
                                  "could not send admission gate");
    }
  }
}

void SessionController::handle_pending_message(const TransportEvent& event) {
  if (event.delivery != Delivery::RELIABLE_ORDERED) {
    transport_.close_connection(event.connection_id, kInvalidProtocolReason,
                                "admission gate must be reliable");
    return;
  }
  if (snapshot_.state.role == SessionRole::HOST) {
    if (!pending_gates_.contains(event.connection_id))
      return;
    ClientGate gate;
    const auto& descriptor = adapter_.descriptor();
    if (!decode_client_gate(event.payload, gate))
      return reject(event.connection_id, RejectionReason::MALFORMED_GATE);
    if (gate.compatibility_identity != descriptor.compatibility_identity) {
      return reject(event.connection_id, RejectionReason::VERSION_MISMATCH,
                    descriptor.compatibility_identity);
    }
    if (gate.game_id != descriptor.game_id)
      return reject(event.connection_id, RejectionReason::WRONG_GAME);
    const auto pending = pending_gates_[event.connection_id];
    if (banned_addresses_.contains(pending.remote_address))
      return reject(event.connection_id, RejectionReason::KICKED);
    if (gate.room_code != room_code_)
      return reject(event.connection_id, RejectionReason::WRONG_ROOM_CODE);
    const PlayerSlot next = [&]() {
      for (PlayerSlot id = 1; id < snapshot_.state.player_limit; ++id) {
        if (!registry_.find_player(id))
          return id;
      }
      return kInvalidPlayerSlot;
    }();
    if (next == kInvalidPlayerSlot)
      return reject(event.connection_id, RejectionReason::HOST_FULL);
    auto* session = registry_.bind(event.connection_id, next, PlayerCharacter::UNKNOWN);
    if (!session)
      return reject(event.connection_id, RejectionReason::HOST_FULL);
    session->remote_address = pending.remote_address;
    session->steam_id = pending.steam_id;
    auto& lifecycle = lifecycle_states_[next];
    advance_nonzero_sequence(lifecycle.generation);
    lifecycle.active = false;
    announced_lifecycle_generations_[next] = lifecycle.generation;
    profile_generations_[next] = 0;
    pending_gates_.erase(event.connection_id);
    lg::debug("[MP-Session] Accepted connection {} as player {}.", event.connection_id, next);
    const auto response = encode_server_gate({.accepted = true,
                                              .player_slot = next,
                                              .host_player_slot = 0,
                                              .player_capacity = snapshot_.state.player_limit,
                                              .lifecycle_generation = lifecycle_states_[next].generation});
    if (!transport_.send(event.connection_id, response, TransportLane::CONTROL_RELIABLE)) {
      host_departure(event.connection_id, kInvalidProtocolReason);
      transport_.close_connection(event.connection_id, kInvalidProtocolReason,
                                  "could not accept admission gate");
    }
    return;
  }
  ServerGate gate;
  if (!decode_server_gate(event.payload, gate)) {
    transport_.close_connection(event.connection_id, kInvalidProtocolReason,
                                "invalid server admission gate");
    return;
  }
  if (!gate.accepted) {
    snapshot_.state.status = SessionStatus::FAILED;
    snapshot_.rejection = gate.rejection;
    snapshot_.required_identity = std::move(gate.required_identity);
    transport_.close_connection(event.connection_id, kInvalidProtocolReason, "admission rejected");
    return;
  }
  if (gate.player_slot == gate.host_player_slot || gate.host_player_slot != 0 ||
      gate.player_slot >= gate.player_capacity || gate.player_capacity < 2 ||
      gate.lifecycle_generation == 0 || !registry_.configure(gate.player_capacity) ||
      !registry_.bind(event.connection_id, gate.host_player_slot, PlayerCharacter::UNKNOWN)) {
    transport_.close_connection(event.connection_id, kInvalidProtocolReason,
                                "invalid player assignment");
    return;
  }
  snapshot_.state.status = SessionStatus::LOBBY;
  snapshot_.state.local_player_slot = gate.player_slot;
  snapshot_.state.host_player_slot = gate.host_player_slot;
  snapshot_.state.player_limit = gate.player_capacity;
  profiles_.assign(gate.player_capacity, {});
  lifecycle_states_ = {};
  announced_lifecycle_generations_ = {};
  profile_generations_ = {};
  lifecycle_states_[gate.player_slot] = {.generation = gate.lifecycle_generation, .active = false};
  announced_lifecycle_generations_[gate.player_slot] = gate.lifecycle_generation;
  local_profile_.player_slot = gate.player_slot;
  if (!validate_profile(local_profile_, gate.player_slot)) {
    transport_.close_connection(event.connection_id, kInvalidProtocolReason,
                                "invalid local profile");
    return;
  }
  adapter_.session_started(snapshot_.state);
  adapter_session_active_ = true;
  lg::debug("[MP-Session] Admission accepted; assigned local player {} (host {}).",
            gate.player_slot, gate.host_player_slot);
  send_control({.kind = ControlKind::PROFILE, .profile = local_profile_},
               Audience::one(event.connection_id));
}

void SessionController::host_departure(const ConnectionId connection,
                                       const int reason,
                                       const PlayerDepartureReason departure) {
  const auto* player = registry_.find_connection(connection);
  if (!player)
    return;
  const auto id = player->player_slot;
  if (id >= profiles_.size())
    return;
  profiles_[id] = {};
  profile_generations_[id] = 0;
  // Retire the old occupant at a new generation so any queued ACTIVE barrier
  // for the previous occupant is stale, even across the reliable-lane boundary.
  advance_nonzero_sequence(lifecycle_states_[id].generation);
  lifecycle_states_[id].active = false;
  announced_lifecycle_generations_[id] = lifecycle_states_[id].generation;
  registry_.release_connection(connection);
  lg::debug("[MP-Session] Player {} (connection {}) departed with reason {}.", id, connection,
            reason);
  send_lifecycle(id, Audience::everyone(), departure);
  send_control({.kind = ControlKind::DEPARTURE,
                .lifecycle_generation = lifecycle_states_[id].generation,
                .player_slot = id,
                .reason = static_cast<uint8_t>(departure)},
               Audience::everyone());
  adapter_.player_departed(id, departure);
  clear_countdown();
}

void SessionController::handle_admitted_message(const TransportEvent& event) {
  const auto* player = registry_.find_connection(event.connection_id);
  if (!player)
    return;
  MessageFrame frame;
  if (!decode_message_frame(event.payload, frame) ||
      (snapshot_.state.role == SessionRole::HOST && frame.origin != player->player_slot) ||
      (snapshot_.state.role == SessionRole::CLIENT &&
       event.connection_id != transport_.host_connection_id())) {
    transport_.close_connection(event.connection_id, kInvalidProtocolReason,
                                "invalid authenticated origin");
    return;
  }
  if (frame.kind == FrameKind::CONTROL) {
    handle_control(event.connection_id, player->player_slot, frame.origin, event.delivery,
                   frame.payload, last_pump_ms_);
  } else if (frame.kind == FrameKind::BOOTSTRAP) {
    handle_bootstrap(event.connection_id, frame.origin, event.delivery, frame.payload);
  } else if (frame.kind == FrameKind::LIFECYCLE) {
    handle_lifecycle(event.connection_id, frame.origin, event.delivery, event.lane, frame.payload);
  } else if (frame.kind == FrameKind::GAMEPLAY) {
    handle_gameplay(event.connection_id, player->player_slot, frame.origin, event.delivery,
                    event.lane, frame.payload);
  } else {
    transport_.close_connection(event.connection_id, kInvalidProtocolReason, "unknown frame kind");
  }
}

void SessionController::handle_control(const ConnectionId connection,
                                       const PlayerSlot player_slot,
                                       const PlayerSlot origin_id,
                                       const Delivery delivery,
                                       const std::span<const uint8_t> payload,
                                       const uint64_t now_ms) {
  if (snapshot_.state.role == SessionRole::HOST) {
    auto* player = registry_.find_connection(connection);
    if (!player)
      return;
    if (const auto refill = (now_ms - player->control_budget_updated_ms) / kControlBudgetRefillMs;
        refill != 0) {
      player->control_budget = static_cast<uint8_t>(std::min<uint64_t>(
          PlayerSession::kControlBudgetMaximum, player->control_budget + refill));
      player->control_budget_updated_ms += refill * kControlBudgetRefillMs;
    }
    if (player->control_budget == 0) {
      transport_.close_connection(connection, kInvalidProtocolReason,
                                  "control rate limit exceeded");
      return;
    }
    --player->control_budget;
  }
  ControlMessage message;
  if (delivery != Delivery::RELIABLE_ORDERED ||
      !decode_control_message(payload, adapter_.descriptor().maximum_profile_extension_bytes,
                              snapshot_.state.player_limit, message)) {
    transport_.close_connection(connection, kInvalidProtocolReason, "invalid control message");
    return;
  }
  if (message.kind == ControlKind::CHAT) {
    if (origin_id >= profiles_.size() || profiles_[origin_id].player_slot == kInvalidPlayerSlot)
      return;
    if (snapshot_.state.role == SessionRole::HOST) {
      const auto* player = registry_.find_player(player_slot);
      if (!player || !player->identity_ready)
        return;
    }
    receive_chat(origin_id, std::move(message.chat_text));
    return;
  }
  if (snapshot_.state.role == SessionRole::HOST)
    handle_host_control(connection, player_slot, std::move(message));
  else if (connection == transport_.host_connection_id() &&
           origin_id == snapshot_.state.host_player_slot)
    handle_client_control(connection, std::move(message), now_ms);
}

void SessionController::handle_host_control(const ConnectionId connection,
                                            const PlayerSlot player_slot,
                                            ControlMessage message) {
  if (!control_allowed_from(message.kind, SessionRole::CLIENT)) {
    transport_.close_connection(connection, kInvalidProtocolReason, "unauthorized control message");
    return;
  }
  auto* session = registry_.find_player(player_slot);
  if (!session || player_slot == 0 || player_slot >= profiles_.size())
    return;
  auto& profile = profiles_[player_slot];
  if (message.kind == ControlKind::PROFILE) {
    if (message.profile_generation == 0 ||
        message.profile_generation != lifecycle_states_[player_slot].generation ||
        !validate_profile(message.profile, player_slot)) {
      transport_.close_connection(connection, kInvalidProtocolReason, "invalid player profile");
      return;
    }
    message.profile.steam_id = session->steam_id;
    message.profile.lan = is_lan_address(session->remote_address);
    if (session->identity_ready && message.profile.character != profile.character &&
        !character_change_allowed(profile))
      return;
    if (session->identity_ready && profile == message.profile)
      return;
    const bool first_profile = !session->identity_ready;
    profile = std::move(message.profile);
    session->character = profile.character;
    session->profile = profile;
    session->identity_ready = true;
    profile_generations_[player_slot] = message.profile_generation;
    lg::debug("[MP-Session] Player {} profile accepted; gameplay and bootstrap are ready.",
              player_slot);
    if (first_profile) {
      lifecycle_states_[player_slot].active = true;
      announced_lifecycle_generations_[player_slot] = lifecycle_states_[player_slot].generation;
      send_lifecycle(player_slot, Audience::everyone());
      publish_lifecycle_snapshot(connection, player_slot);
      publish_roster(connection);
    }
    broadcast_profile(profile);
    adapter_.player_profile_changed(profile);
    if (first_profile && snapshot_.countdown_active &&
        snapshot_.countdown_target_ms > last_pump_ms_) {
      const auto remaining_ms = snapshot_.countdown_target_ms - last_pump_ms_;
      send_control({.kind = ControlKind::START_COUNTDOWN,
                    .value = static_cast<uint32_t>((remaining_ms + 999) / 1000)},
                   Audience::one(connection));
    }
    if (first_profile && snapshot_.state.status == SessionStatus::IN_GAME) {
      session->bootstrap_pending = true;
      session->bootstrap_sent_once = false;
      session->bootstrap_payload.clear();
      session->bootstrap_generation = next_bootstrap_generation();
    }
  } else if (message.kind == ControlKind::SET_CHARACTER) {
    if (!valid_character(message.character)) {
      transport_.close_connection(connection, kInvalidProtocolReason, "invalid player character");
      return;
    }
    if (!session->identity_ready || profile.ready ||
        snapshot_.state.status != SessionStatus::LOBBY || snapshot_.countdown_active ||
        profile.character == message.character)
      return;
    profile.character = message.character;
    session->character = message.character;
    session->profile = profile;
    broadcast_profile(profile);
    adapter_.player_profile_changed(profile);
  } else if (message.kind == ControlKind::SET_READY) {
    if (!session->identity_ready || profile.ready == message.ready)
      return;
    profile.ready = message.ready;
    session->profile = profile;
    broadcast_profile(profile);
    adapter_.player_profile_changed(profile);
  } else if (message.kind == ControlKind::BOOTSTRAP_ACK) {
    registry_.acknowledge_bootstrap(player_slot, message.value);
  }
}

void SessionController::handle_client_control(const ConnectionId connection,
                                              ControlMessage message,
                                              const uint64_t now_ms) {
  if (!control_allowed_from(message.kind, SessionRole::HOST)) {
    transport_.close_connection(connection, kInvalidProtocolReason, "unauthorized control message");
    return;
  }
  if (message.kind == ControlKind::PROFILE) {
    const auto slot = message.profile.player_slot;
    if (slot >= profiles_.size() || message.profile_generation == 0 ||
        !validate_profile(message.profile, slot)) {
      transport_.close_connection(connection, kInvalidProtocolReason, "invalid player profile");
      return;
    }
    const auto confirmed_generation = lifecycle_states_[slot].generation;
    if ((confirmed_generation != 0 && message.profile_generation != confirmed_generation &&
         !sequence_is_newer(message.profile_generation, confirmed_generation)) ||
        (announced_lifecycle_generations_[slot] != 0 &&
         message.profile_generation != announced_lifecycle_generations_[slot] &&
         !sequence_is_newer(message.profile_generation, announced_lifecycle_generations_[slot])) ||
        (profile_generations_[slot] != 0 && message.profile_generation != profile_generations_[slot] &&
         !sequence_is_newer(message.profile_generation, profile_generations_[slot])))
      return;
    const bool changed = profiles_[slot] != message.profile ||
                         profile_generations_[slot] != message.profile_generation;
    profiles_[slot] = message.profile;
    profile_generations_[slot] = message.profile_generation;
    if (announced_lifecycle_generations_[slot] == 0 ||
        sequence_is_newer(message.profile_generation, announced_lifecycle_generations_[slot]))
      announced_lifecycle_generations_[slot] = message.profile_generation;
    if (changed)
      apply_client_profile_if_ready(slot);
  } else if (message.kind == ControlKind::ROSTER) {
    if (message.roster_generations.size() != profiles_.size()) {
      transport_.close_connection(connection, kInvalidProtocolReason, "invalid roster lifecycle table");
      return;
    }
    const auto previous_profiles = profiles_;
    const auto previous_profile_generations = profile_generations_;
    std::vector<PlayerProfile> roster(profiles_.size());
    std::vector<uint32_t> roster_profile_generations(profiles_.size(), 0);
    std::vector<bool> seen(profiles_.size(), false);
    for (auto profile : message.roster) {
      const auto slot = profile.player_slot;
      if (slot >= roster.size() || seen[slot] || message.roster_generations[slot] == 0 ||
          !validate_profile(profile, slot) ||
          std::ranges::any_of(roster, [&](const auto& existing) {
            return existing.player_slot != kInvalidPlayerSlot &&
                   existing.player_id == profile.player_id;
          })) {
        transport_.close_connection(connection, kInvalidProtocolReason, "invalid player roster");
        return;
      }
      seen[slot] = true;
      roster_profile_generations[slot] = message.roster_generations[slot];
      roster[slot] = std::move(profile);
    }
    for (PlayerSlot slot = 0; slot < message.roster_generations.size(); ++slot) {
      const auto generation = message.roster_generations[slot];
      if (generation != 0 &&
          (announced_lifecycle_generations_[slot] == 0 ||
           sequence_is_newer(generation, announced_lifecycle_generations_[slot])))
        announced_lifecycle_generations_[slot] = generation;
    }
    profiles_ = std::move(roster);
    profile_generations_ = {};
    for (PlayerSlot slot = 0; slot < profiles_.size(); ++slot) {
      profile_generations_[slot] = roster_profile_generations[slot];
      if (profiles_[slot].player_slot != kInvalidPlayerSlot &&
          (previous_profiles[slot] != profiles_[slot] ||
           previous_profile_generations[slot] != profile_generations_[slot]))
        apply_client_profile_if_ready(slot);
    }
  } else if (message.kind == ControlKind::PLAYER_PINGS) {
    if (message.player_pings[snapshot_.state.host_player_slot] != 0) {
      transport_.close_connection(connection, kInvalidProtocolReason, "invalid host ping");
      return;
    }
    snapshot_.player_pings = std::move(message.player_pings);
  } else if (message.kind == ControlKind::DEPARTURE) {
    if (message.player_slot == snapshot_.state.host_player_slot ||
        message.player_slot >= profiles_.size()) {
      transport_.close_connection(connection, kInvalidProtocolReason, "invalid player departure");
      return;
    }
    const auto slot = message.player_slot;
    const auto announced_generation = announced_lifecycle_generations_[slot];
    if (announced_generation != 0 && message.lifecycle_generation != announced_generation &&
        !sequence_is_newer(message.lifecycle_generation, announced_generation))
      return;
    auto& lifecycle = lifecycle_states_[slot];
    const auto previous_lifecycle = lifecycle;
    const auto lifecycle_result =
        apply_player_lifecycle_update(lifecycle, message.lifecycle_generation, false);
    if (lifecycle_result == LifecycleUpdateResult::INVALID) {
      transport_.close_connection(connection, kInvalidProtocolReason,
                                  "invalid departure lifecycle generation");
      return;
    }
    if (lifecycle_result == LifecycleUpdateResult::STALE)
      return;
    if (announced_generation == 0 ||
        sequence_is_newer(message.lifecycle_generation, announced_generation))
      announced_lifecycle_generations_[slot] = message.lifecycle_generation;
    if (lifecycle_result == LifecycleUpdateResult::APPLIED && previous_lifecycle.active)
      adapter_.player_departed(slot, static_cast<PlayerDepartureReason>(message.reason));
    const auto profile_generation = profile_generations_[slot];
    if (profile_generation == 0 || profile_generation == message.lifecycle_generation ||
        !sequence_is_newer(profile_generation, message.lifecycle_generation)) {
      profiles_[slot] = {};
      profile_generations_[slot] = 0;
    }
    if (slot < snapshot_.player_pings.size())
      snapshot_.player_pings[slot] = kUnknownPlayerPing;
    clear_countdown();
  } else if (message.kind == ControlKind::START_COUNTDOWN) {
    snapshot_.countdown_active = true;
    snapshot_.countdown_target_ms = now_ms + static_cast<uint64_t>(message.value) * 1000;
  } else if (message.kind == ControlKind::CANCEL_COUNTDOWN) {
    clear_countdown();
  } else if (message.kind == ControlKind::START_GAME) {
    snapshot_.state.status = SessionStatus::GAME_STARTING;
    clear_countdown();
  } else if (message.kind == ControlKind::RETURN_TO_LOBBY) {
    return_to_lobby();
  } else if (message.kind == ControlKind::SESSION_CLOSE) {
    snapshot_.player_pings.clear();
    host_closed_session(message.reason);
    transport_.close_connection(connection, message.reason, "session closed by host");
  }
}

void SessionController::handle_lifecycle(const ConnectionId connection,
                                           const PlayerSlot origin,
                                           const Delivery delivery,
                                           const TransportLane lane,
                                           const std::span<const uint8_t> payload) {
  if (snapshot_.state.role != SessionRole::CLIENT ||
      connection != transport_.host_connection_id() || origin != snapshot_.state.host_player_slot ||
      delivery != Delivery::RELIABLE_ORDERED || lane != TransportLane::GAMEPLAY_RELIABLE) {
    transport_.close_connection(connection, kInvalidProtocolReason, "unauthorized lifecycle barrier");
    return;
  }
  PlayerLifecycleEnvelope envelope;
  if (!decode_player_lifecycle_envelope(payload, envelope) ||
      envelope.player_slot >= snapshot_.state.player_limit) {
    transport_.close_connection(connection, kInvalidProtocolReason, "invalid lifecycle barrier");
    return;
  }
  auto& state = lifecycle_states_[envelope.player_slot];
  const auto previous = state;
  const auto result =
      apply_player_lifecycle_update(state, envelope.generation, envelope.active);
  if (result == LifecycleUpdateResult::STALE || result == LifecycleUpdateResult::UNCHANGED)
    return;
  if (announced_lifecycle_generations_[envelope.player_slot] == 0 ||
      sequence_is_newer(envelope.generation,
                        announced_lifecycle_generations_[envelope.player_slot]))
    announced_lifecycle_generations_[envelope.player_slot] = envelope.generation;
  if (result == LifecycleUpdateResult::INVALID) {
    transport_.close_connection(connection, kInvalidProtocolReason, "invalid lifecycle generation");
    return;
  }
  if (previous.active &&
      (previous.generation != envelope.generation || !envelope.active)) {
    adapter_.player_departed(envelope.player_slot, envelope.reason);
  }
  if (!envelope.active) {
    const auto profile_generation = profile_generations_[envelope.player_slot];
    // An inactive snapshot can cross the CONTROL_RELIABLE lane after the
    // matching profile has already arrived. Preserve a profile from the same
    // generation; only a strictly newer retirement generation invalidates it.
    // Host departure advances the generation before publishing its inactive
    // barrier, so genuinely retired profiles are still cleared here.
    if (profile_generation != 0 &&
        sequence_is_newer(envelope.generation, profile_generation)) {
      profiles_[envelope.player_slot] = {};
      profile_generations_[envelope.player_slot] = 0;
    }
    return;
  }
  apply_client_profile_if_ready(envelope.player_slot);
}

void SessionController::send_lifecycle(const PlayerSlot player_slot,
                                       const Audience& audience,
                                       const PlayerDepartureReason reason) {
  if (snapshot_.state.role != SessionRole::HOST ||
      player_slot >= snapshot_.state.player_limit ||
      lifecycle_states_[player_slot].generation == 0)
    return;
  const auto bytes = encode_player_lifecycle_envelope({
      .player_slot = player_slot,
      .generation = lifecycle_states_[player_slot].generation,
      .active = lifecycle_states_[player_slot].active,
      .reason = reason});
  if (!bytes.empty())
    send_frame(FrameKind::LIFECYCLE, audience, snapshot_.state.local_player_slot, bytes,
               TransportLane::GAMEPLAY_RELIABLE);
}

void SessionController::publish_lifecycle_snapshot(const ConnectionId connection,
                                                    const PlayerSlot already_sent) {
  if (snapshot_.state.role != SessionRole::HOST)
    return;
  for (PlayerSlot slot = 0; slot < snapshot_.state.player_limit; ++slot) {
    if (slot == already_sent || lifecycle_states_[slot].generation == 0)
      continue;
    send_lifecycle(slot, Audience::one(connection));
  }
}

void SessionController::apply_client_profile_if_ready(const PlayerSlot player_slot) {
  if (player_slot >= profiles_.size() ||
      profiles_[player_slot].player_slot == kInvalidPlayerSlot ||
      !player_lifecycle_matches(lifecycle_states_[player_slot], profile_generations_[player_slot]))
    return;
  adapter_.player_profile_changed(profiles_[player_slot]);
}

void SessionController::handle_gameplay(const ConnectionId connection,
                                        const PlayerSlot player_slot,
                                        const PlayerSlot origin,
                                        const Delivery delivery,
                                        const TransportLane lane,
                                        const std::span<const uint8_t> payload) {
  GameplayEnvelope envelope;
  if (!decode_gameplay_envelope(payload, envelope) || origin >= snapshot_.state.player_limit ||
      (snapshot_.state.role == SessionRole::CLIENT &&
       origin == snapshot_.state.local_player_slot)) {
    transport_.close_connection(connection, kInvalidProtocolReason, "invalid gameplay envelope");
    return;
  }
  if (!player_lifecycle_matches(lifecycle_states_[origin], envelope.lifecycle_generation) ||
      (announced_lifecycle_generations_[origin] != 0 &&
       envelope.lifecycle_generation != announced_lifecycle_generations_[origin]))
    return;
  const auto* policy = find_message_policy(adapter_.packets().policies(), envelope.message_id);
  if (!policy || envelope.payload.size() > policy->maximum_payload_bytes ||
      !can_receive_message(*policy, snapshot_.state.role) || policy->delivery != delivery ||
      gameplay_lane(*policy) != lane) {
    transport_.close_connection(connection, kInvalidProtocolReason, "gameplay policy violation");
    return;
  }
  const GameplayMessage message = {
      .origin = {.connection_id = connection,
                 .authenticated_player_slot = origin,
                 .from_host = snapshot_.state.role == SessionRole::CLIENT},
      .message_id = envelope.message_id,
      .sequence = envelope.sequence,
      .received_at_ms = last_pump_ms_,
      .payload = envelope.payload};
  auto [disposition, canonical_payload, relay_recipients] =
      adapter_.packets().receive(message, *this);
  if (disposition == PayloadDisposition::DISCONNECT) {
    transport_.close_connection(connection, kInvalidProtocolReason, "gameplay capacity exceeded");
    return;
  }
  if (disposition == PayloadDisposition::REJECT) {
    if (!gameplay_rejection_observed_) {
      gameplay_rejection_observed_ = true;
      lg::warn("[MP-Session] Game adapter rejected the first received '{}' payload from player {}.",
               policy->name, origin);
    }
    return;
  }
  if (!gameplay_receive_observed_) {
    gameplay_receive_observed_ = true;
    lg::debug("[MP-Session] Gameplay receive path active: accepted '{}' from player {}.",
              policy->name, origin);
  }
  if (disposition == PayloadDisposition::CONSUME_AND_RELAY &&
      snapshot_.state.role == SessionRole::HOST &&
      canonical_payload.size() <= policy->maximum_payload_bytes) {
    const auto bytes = encode_gameplay_envelope(envelope.message_id, envelope.lifecycle_generation,
                                                envelope.sequence, canonical_payload);
    if (!relay_recipients) {
      send_frame(FrameKind::GAMEPLAY, Audience::everyone_except_origin(), origin, bytes,
                 gameplay_lane(*policy));
    } else {
      std::array<bool, static_cast<size_t>(kInvalidPlayerSlot) + 1> relayed = {};
      for (const auto target : *relay_recipients) {
        if (target >= snapshot_.state.player_limit || target == origin || relayed[target]) {
          lg::warn("[MP-Session] Adapter supplied an invalid relay target {} for '{}'.", target,
                   policy->name);
          continue;
        }
        const auto* player_session = registry_.find_player(target);
        if (!player_session || !player_session->accepted)
          continue;
        relayed[target] = true;
        send_frame(FrameKind::GAMEPLAY, Audience::one(player_session->connection_id), origin, bytes,
                   gameplay_lane(*policy));
      }
    }
  }
}

void SessionController::handle_bootstrap(const ConnectionId connection,
                                         const PlayerSlot origin,
                                         const Delivery delivery,
                                         const std::span<const uint8_t> payload) {
  if (snapshot_.state.role != SessionRole::CLIENT ||
      connection != transport_.host_connection_id() || origin != snapshot_.state.host_player_slot ||
      delivery != Delivery::RELIABLE_ORDERED) {
    transport_.close_connection(connection, kInvalidProtocolReason, "unauthorized bootstrap");
    return;
  }
  BootstrapEnvelope envelope;
  if (!decode_bootstrap_envelope(payload, envelope) || envelope.generation == 0) {
    transport_.close_connection(connection, kInvalidProtocolReason, "invalid bootstrap envelope");
    return;
  }
  if (last_applied_bootstrap_ != 0 &&
      !sequence_is_newer(envelope.generation, last_applied_bootstrap_)) {
    if (envelope.generation != last_applied_bootstrap_)
      return;
  } else if (!adapter_.apply_bootstrap(envelope.generation, envelope.payload)) {
    return;
  }
  {
    last_applied_bootstrap_ = envelope.generation;
    send_control({.kind = ControlKind::BOOTSTRAP_ACK, .value = envelope.generation},
                 Audience::one(connection));
  }
}

std::optional<uint32_t> SessionController::send_gameplay(const uint8_t message_id,
                                                         const Audience& audience,
                                                         const std::span<const uint8_t> payload) {
  const auto* policy = find_message_policy(adapter_.packets().policies(), message_id);
  if (!gameplay_active(snapshot_.state.status) || !policy ||
      !can_send_message(*policy, snapshot_.state.role) ||
      payload.size() > policy->maximum_payload_bytes ||
      snapshot_.state.local_player_slot == kInvalidPlayerSlot ||
      !player_lifecycle_matches(lifecycle_states_[snapshot_.state.local_player_slot],
                                lifecycle_states_[snapshot_.state.local_player_slot].generation))
    return std::nullopt;
  auto& sequence = outbound_sequences_[message_id];
  advance_nonzero_sequence(sequence);
  const auto bytes = encode_gameplay_envelope(
      message_id, lifecycle_states_[snapshot_.state.local_player_slot].generation, sequence, payload);
  const auto result = send_frame(FrameKind::GAMEPLAY, audience, snapshot_.state.local_player_slot,
                                 bytes, gameplay_lane(*policy));
  if (result == FrameSendResult::REJECTED)
    return std::nullopt;
  if (result == FrameSendResult::QUEUED && !gameplay_send_observed_) {
    gameplay_send_observed_ = true;
    lg::debug("[MP-Session] Gameplay send path active: sent '{}'.", policy->name);
  }
  return sequence;
}

bool SessionController::cadence_due(const uint8_t message_id,
                                    const uint64_t now_ms,
                                    const bool dirty) {
  const auto* policy = find_message_policy(adapter_.packets().policies(), message_id);
  return policy && cadence_.due(*policy, now_ms, dirty, pressure_.pressure());
}

uint32_t SessionController::estimated_rtt_ms(const PlayerSlot player_slot) const {
  const auto connections = transport_.connection_snapshots();
  if (snapshot_.state.role == SessionRole::CLIENT && !connections.empty()) {
    return static_cast<uint32_t>((std::max)(connections.front().ping_ms, 0));
  }
  for (const auto& connection : connections) {
    if (const auto* binding = registry_.find_connection(connection.connection_id);
        binding && binding->player_slot == player_slot) {
      return static_cast<uint32_t>((std::max)(connection.ping_ms, 0));
    }
  }
  return 0;
}

bool SessionController::severe_pressure_sustained(const uint64_t now_ms) const {
  return pressure_.pressure() == NetworkPressure::SEVERE &&
         now_ms - pressure_.severe_since_ms() >= 2000;
}

std::string SessionController::invite_for_address(const std::string_view address,
                                                  const uint16_t port) const {
  if (snapshot_.state.role != SessionRole::HOST || address.empty())
    return {};
  return make_invite(address, port, room_code_);
}

void SessionController::host_closed_session(const uint8_t reason) {
  snapshot_.state.status = SessionStatus::HOST_LEFT;
  snapshot_.close_reason = reason;
  if (reason == kSessionCloseKicked)
    snapshot_.rejection = RejectionReason::KICKED;
  clear_countdown();
  reset_adapter_session();
}

bool SessionController::kick(const PlayerSlot player_slot) {
  if (snapshot_.state.role != SessionRole::HOST || player_slot == snapshot_.state.local_player_slot)
    return false;
  const auto* player = registry_.find_player(player_slot);
  if (!player)
    return false;
  const auto connection = player->connection_id;
  banned_addresses_.insert(player->remote_address);
  send_control({.kind = ControlKind::SESSION_CLOSE, .reason = kSessionCloseKicked},
               Audience::one(connection));
  host_departure(connection, kSessionCloseReasonBase + kSessionCloseKicked,
                 PlayerDepartureReason::KICKED);
  transport_.close_connection(connection, kSessionCloseReasonBase + kSessionCloseKicked,
                              "removed by host");
  return true;
}

void SessionController::reject(const ConnectionId connection,
                               const RejectionReason reason,
                               const std::string_view required) {
  const auto pending = pending_gates_.find(connection);
  if (pending == pending_gates_.end())
    return;
  lg::warn("[MP-Session] Rejected pending connection {} from {} (reason {}).", connection,
           pending->second.remote_address, static_cast<uint8_t>(reason));
  auto& [window_started_ms, blocked_until_ms, count] =
      rejection_throttles_[pending->second.remote_address];
  if (last_pump_ms_ - window_started_ms >= kRejectionWindowMs) {
    window_started_ms = last_pump_ms_;
    count = 0;
  }
  if (++count >= kRejectionsPerWindow) {
    blocked_until_ms = last_pump_ms_ + kRejectionThrottleMs;
  }
  const auto response =
      encode_server_gate({.rejection = reason, .required_identity = std::string(required)});
  transport_.send(connection, response, TransportLane::CONTROL_RELIABLE);
  pending_gates_.erase(pending);
  pending_rejection_closes_[connection] = last_pump_ms_ + kRejectionCloseDelayMs;
}

FrameSendResult SessionController::send_frame(const FrameKind kind,
                                              const Audience& audience,
                                              const PlayerSlot origin,
                                              const std::span<const uint8_t> payload,
                                              const TransportLane lane) {
  if (payload.empty() || origin == kInvalidPlayerSlot)
    return FrameSendResult::REJECTED;
  if (snapshot_.state.role == SessionRole::HOST) {
    if (origin != snapshot_.state.local_player_slot && !registry_.find_player(origin))
      return FrameSendResult::REJECTED;
  } else if (snapshot_.state.role == SessionRole::CLIENT) {
    if (origin != snapshot_.state.local_player_slot)
      return FrameSendResult::REJECTED;
  } else {
    return FrameSendResult::REJECTED;
  }
  const auto frame = encode_message_frame(kind, origin, payload);
  if (frame.empty())
    return FrameSendResult::REJECTED;
  std::vector<ConnectionId> recipients;
  if (audience.kind == AudienceKind::CONNECTION) {
    recipients.push_back(audience.connection_id);
  } else if (snapshot_.state.role == SessionRole::CLIENT) {
    recipients.push_back(transport_.host_connection_id());
  } else {
    for (const auto& player : registry_.entries()) {
      if (!player.accepted)
        continue;
      if (audience.kind == AudienceKind::EVERYONE_EXCEPT_ORIGIN && player.player_slot == origin)
        continue;
      recipients.push_back(player.connection_id);
    }
  }
  return submit_frame(
      recipients, frame, kind, lane,
      [this](const auto connection, const auto bytes, const auto selected_lane) {
        return transport_.send(connection, bytes, selected_lane);
      },
      [this](const auto connection) {
        transport_.close_connection(connection, kReliableSendFailureReason,
                                    "reliable frame submission failed");
      });
}

void SessionController::request_bootstrap() {
  if (snapshot_.state.role != SessionRole::HOST)
    return;
  registry_.request_bootstrap_for_all(next_bootstrap_generation());
  bootstrap_send_deferred_ = true;
}

void SessionController::send_pending_bootstraps(const uint64_t now_ms) {
  if (bootstrap_send_deferred_) {
    bootstrap_send_deferred_ = false;
    return;
  }
  for (auto& player : registry_.entries()) {
    if (!player.bootstrap_pending || !player.identity_ready ||
        (player.bootstrap_sent_once &&
         now_ms - player.last_bootstrap_send_time < kBootstrapRetryMs))
      continue;
    if (player.bootstrap_payload.empty()) {
      player.bootstrap_payload =
          adapter_.create_bootstrap(player.player_slot, player.bootstrap_generation);
      if (player.bootstrap_payload.empty() ||
          player.bootstrap_payload.size() > adapter_.descriptor().maximum_payload_bytes) {
        continue;
      }
    }
    const auto bytes =
        encode_bootstrap_envelope(player.bootstrap_generation, player.bootstrap_payload);
    if (send_frame(FrameKind::BOOTSTRAP, Audience::one(player.connection_id), 0, bytes,
                   TransportLane::CONTROL_RELIABLE) == FrameSendResult::QUEUED) {
      player.bootstrap_sent_once = true;
      player.last_bootstrap_send_time = now_ms;
    }
  }
}

void SessionController::send_control(const ControlMessage& message, const Audience& audience) {
  ControlMessage outgoing = message;
  if (outgoing.kind == ControlKind::PROFILE &&
      outgoing.profile.player_slot < lifecycle_states_.size() && outgoing.profile_generation == 0)
    outgoing.profile_generation = lifecycle_states_[outgoing.profile.player_slot].generation;
  if (outgoing.kind == ControlKind::ROSTER && outgoing.roster_generations.empty()) {
    outgoing.roster_generations.reserve(snapshot_.state.player_limit);
    for (PlayerSlot slot = 0; slot < snapshot_.state.player_limit; ++slot)
      outgoing.roster_generations.push_back(lifecycle_states_[slot].generation);
  }
  const auto bytes =
      encode_control_message(outgoing, adapter_.descriptor().maximum_profile_extension_bytes);
  if (!bytes.empty() && snapshot_.state.local_player_slot != kInvalidPlayerSlot) {
    send_frame(FrameKind::CONTROL, audience, snapshot_.state.local_player_slot, bytes,
               TransportLane::CONTROL_RELIABLE);
  }
}

bool SessionController::send_chat(std::string text) {
  if (!valid_chat_text(text) || snapshot_.state.local_player_slot == kInvalidPlayerSlot ||
      (snapshot_.state.status != SessionStatus::LOBBY &&
       snapshot_.state.status != SessionStatus::GAME_STARTING &&
       snapshot_.state.status != SessionStatus::IN_GAME))
    return false;
  if (snapshot_.state.role == SessionRole::HOST) {
    receive_chat(snapshot_.state.local_player_slot, std::move(text));
  } else {
    send_control({.kind = ControlKind::CHAT, .chat_text = std::move(text)},
                 Audience::one(transport_.host_connection_id()));
  }
  return true;
}

void SessionController::receive_chat(const PlayerSlot player_slot, std::string text) {
  if (snapshot_.chat.size() == kChatHistoryCapacity)
    snapshot_.chat.erase(snapshot_.chat.begin());
  snapshot_.chat.push_back({.serial = advance_nonzero_sequence(chat_serial_),
                            .player_slot = player_slot,
                            .display_name = profiles_[player_slot].display_name,
                            .text = std::move(text)});
  if (snapshot_.state.role == SessionRole::HOST) {
    const auto bytes =
        encode_control_message({.kind = ControlKind::CHAT, .chat_text = snapshot_.chat.back().text},
                               adapter_.descriptor().maximum_profile_extension_bytes);
    send_frame(FrameKind::CONTROL, Audience::everyone(), player_slot, bytes,
               TransportLane::CONTROL_RELIABLE);
  }
}

void SessionController::broadcast_profile(const PlayerProfile& profile) {
  send_control({.kind = ControlKind::PROFILE, .profile = profile}, Audience::everyone());
}

void SessionController::publish_roster(const ConnectionId connection) {
  ControlMessage roster = {.kind = ControlKind::ROSTER};
  for (const auto& profile : profiles_) {
    if (profile.player_slot != kInvalidPlayerSlot)
      roster.roster.push_back(profile);
  }
  send_control(roster, Audience::one(connection));
}

bool SessionController::character_change_allowed(const PlayerProfile& profile) const {
  if (snapshot_.state.status == SessionStatus::IN_GAME)
    return adapter_.descriptor().allow_in_game_character_changes;
  return snapshot_.state.status == SessionStatus::LOBBY && !profile.ready &&
         !snapshot_.countdown_active;
}

bool SessionController::set_local_profile(PlayerProfile profile) {
  if (snapshot_.state.role == SessionRole::NONE ||
      (snapshot_.state.status != SessionStatus::LOBBY &&
       snapshot_.state.status != SessionStatus::IN_GAME))
    return false;
  if (!validate_profile(profile, snapshot_.state.local_player_slot))
    return false;
  if (profile.character != local_profile_.character && !character_change_allowed(local_profile_))
    return false;
  profile.steam_id = local_profile_.steam_id;
  profile.lan = local_profile_.lan;
  local_profile_ = profile;
  if (snapshot_.state.role == SessionRole::HOST) {
    profiles_[profile.player_slot] = profile;
    broadcast_profile(profile);
    adapter_.player_profile_changed(profile);
  } else {
    send_control({.kind = ControlKind::PROFILE, .profile = profile},
                 Audience::one(transport_.host_connection_id()));
  }
  return true;
}

bool SessionController::set_character(const PlayerCharacter character) {
  if (snapshot_.state.status != SessionStatus::LOBBY || snapshot_.countdown_active ||
      local_profile_.ready || !valid_character(character))
    return false;
  local_profile_.character = character;
  if (snapshot_.state.role == SessionRole::HOST)
    return set_local_profile(local_profile_);
  send_control({.kind = ControlKind::SET_CHARACTER, .character = character},
               Audience::one(transport_.host_connection_id()));
  return true;
}

bool SessionController::set_ready(const bool ready) {
  if (snapshot_.state.status != SessionStatus::LOBBY)
    return false;
  local_profile_.ready = ready;
  if (snapshot_.state.role == SessionRole::HOST)
    return set_local_profile(local_profile_);
  send_control({.kind = ControlKind::SET_READY, .ready = ready},
               Audience::one(transport_.host_connection_id()));
  return true;
}

bool SessionController::start_countdown(const uint32_t seconds) {
  if (snapshot_.state.role != SessionRole::HOST || snapshot_.state.status != SessionStatus::LOBBY ||
      seconds == 0)
    return false;
  snapshot_.countdown_active = true;
  snapshot_.countdown_target_ms = last_pump_ms_ + static_cast<uint64_t>(seconds) * 1000;
  send_control({.kind = ControlKind::START_COUNTDOWN, .value = seconds}, Audience::everyone());
  return true;
}

bool SessionController::cancel_countdown() {
  if (snapshot_.state.role != SessionRole::HOST || snapshot_.state.status != SessionStatus::LOBBY ||
      !snapshot_.countdown_active)
    return false;
  clear_countdown();
  send_control({.kind = ControlKind::CANCEL_COUNTDOWN}, Audience::everyone());
  return true;
}

bool SessionController::start_game() {
  if (snapshot_.state.role != SessionRole::HOST || snapshot_.state.status != SessionStatus::LOBBY)
    return false;
  snapshot_.state.status = SessionStatus::GAME_STARTING;
  snapshot_.countdown_active = false;
  send_control({.kind = ControlKind::START_GAME}, Audience::everyone());
  return true;
}

void SessionController::enter_game() {
  if (snapshot_.state.role != SessionRole::NONE) {
    const bool entering_game = snapshot_.state.status != SessionStatus::IN_GAME;
    snapshot_.state.status = SessionStatus::IN_GAME;
    if (snapshot_.state.role == SessionRole::HOST && entering_game)
      request_bootstrap();
  }
}

void SessionController::enter_lobby() {
  if (snapshot_.state.role == SessionRole::HOST && session_in_game()) {
    send_control({.kind = ControlKind::RETURN_TO_LOBBY}, Audience::everyone());
    return_to_lobby();
  } else if (snapshot_.state.role != SessionRole::NONE) {
    snapshot_.state.status = SessionStatus::LOBBY;
  }
}

bool SessionController::session_in_game() const {
  return snapshot_.state.status == SessionStatus::GAME_STARTING ||
         snapshot_.state.status == SessionStatus::IN_GAME;
}

void SessionController::return_to_lobby() {
  if (!session_in_game())
    return;
  snapshot_.state.status = SessionStatus::LOBBY;
  clear_countdown();
  for (auto& player : registry_.entries()) {
    player.bootstrap_pending = false;
    player.bootstrap_payload.clear();
  }
  reset_adapter_session();
  adapter_.session_started(snapshot_.state);
  adapter_session_active_ = true;
  for (const auto& profile : profiles_) {
    if (profile.player_slot != kInvalidPlayerSlot)
      adapter_.player_profile_changed(profile);
  }
}

void SessionController::update_snapshot(std::vector<ConnectionSnapshot> connections) {
  snapshot_.players.clear();
  for (const auto& profile : profiles_) {
    if (profile.player_slot != kInvalidPlayerSlot)
      snapshot_.players.push_back(profile);
  }
  for (size_t player_slot = 0; player_slot < snapshot_.player_pings.size(); ++player_slot) {
    if (profiles_[player_slot].player_slot == kInvalidPlayerSlot)
      snapshot_.player_pings[player_slot] = kUnknownPlayerPing;
  }
  snapshot_.connections.clear();
  snapshot_.connections.reserve(connections.size());
  for (auto& connection : connections) {
    const auto* binding = registry_.find_connection(connection.connection_id);
    snapshot_.connections.push_back(
        {.player_slot = binding ? binding->player_slot : kInvalidPlayerSlot,
         .network = std::move(connection)});
  }
  std::ranges::sort(snapshot_.connections, [](const SessionConnectionSnapshot& left,
                                              const SessionConnectionSnapshot& right) {
    return left.player_slot < right.player_slot;
  });
}

void SessionController::sample_player_pings() {
  snapshot_.player_pings.assign(profiles_.size(), kUnknownPlayerPing);
  snapshot_.player_pings[snapshot_.state.host_player_slot] = 0;
  for (const auto& connection : snapshot_.connections) {
    const auto* binding = registry_.find_connection(connection.network.connection_id);
    if (binding && binding->identity_ready && connection.network.ping_ms >= 0) {
      snapshot_.player_pings[binding->player_slot] =
          static_cast<uint16_t>(std::min(connection.network.ping_ms, int{kUnknownPlayerPing - 1}));
    }
  }
}

}  // namespace multiplayer::platform
