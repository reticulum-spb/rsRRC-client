# rsRRC-client

Reusable asynchronous RRC client built on rsReticulum 1.6.2. It is intended for
interactive clients, services, and bots. It is the RRC transport/session layer
used by the adjacent `rsNomadNet` web client.

The client requests a path and recalls the hub identity through the
rsReticulum application API. Link stamp generation runs on the Tokio blocking
pool so that other async tasks can continue while the client connects.

The client supports multiple hubs, room join/part, messages, actions, commands,
automatic PING/PONG handling, connection-state events, verified Reticulum
Resources for large notices, and access to every received protocol envelope.
An application-level heartbeat detects a vanished hub without waiting for the
much longer Reticulum Link stale timeout. Lost HELLO packets are retried, and a
missing WELCOME causes a bounded reconnect instead of an indefinite
`Waiting for WELCOME` state.
Small RRC envelopes are queued as Link packets without waiting for a Reticulum
delivery proof; RRC's own `WELCOME`, `JOINED`, `PARTED`, query replies, and
events remain the authoritative application acknowledgements. This prevents a
missing transport proof from stalling an otherwise accepted room operation.
Each connected `Hub` exposes the parsed WELCOME version, capabilities and
limits advertised by the server. Its `room_states` map tracks structured room
registration, modes, and topics when the hub advertises the optional rsRRC
room-state extension.

Room and member discovery is available without parsing notices manually:

```rust,no_run
# async fn discover(
#   client: rs_rrc_client::RrcClient,
#   hub: [u8; 16],
# ) -> Result<(), rs_rrc_client::Error> {
let rooms = client
    .list_rooms(hub, std::time::Duration::from_secs(30))
    .await?;
let users = client
    .list_users(hub, "bots", std::time::Duration::from_secs(30))
    .await?;
println!("{} rooms, {} users", rooms.len(), users.len());
# Ok(())
# }
```

Every successfully parsed LIST or WHO reply is also published as
`Event::RoomList` or `Event::UserList`. This is useful for long-running bots
that need to react to directory refreshes while another component owns the
request. The latest results are retained in `Hub::public_rooms` and
`Hub::room_users` and can be read later through `RrcClient::hub`. Structured
room-state notices keep the cached public directory current after topic,
registration, and unregistration changes. Membership and nickname-change
events invalidate the affected user cache so callers never mistake stale WHO
data for current state. Concurrent LIST, per-room WHO, and per-hub PING calls
are coalesced into one wire request; all active waiters receive the shared
reply, while timed-out waiters are cancelled independently.

Room administration has typed helpers for registration, topics, room modes
and keys, operator and voice roles, kicks, invites, and bans. These helpers
validate command arguments before sending them; `send_command` remains
available for server-specific extensions.

Actions and identity-addressed direct notices are available through
`send_action` and `send_direct_notice`. Both reject the operation locally when
the hub did not advertise the corresponding capability. Incoming direct
notices retain their target in `Message::destination`.

UTF-8 resources with an RRC text kind are emitted both as `Event::Resource`
and as a normal `Event::Message`. Binary and application-specific resources
remain available through `Event::Resource`.

Long messages and actions are automatically sent as an RRC Resource. The
selection respects the capabilities and packet limit advertised in WELCOME;
attempting Resource delivery to an unsupported hub returns
`Error::ResourcesUnsupported`. Bots can also send arbitrary resources
explicitly:

```rust,no_run
# async fn send(
#   client: rs_rrc_client::RrcClient,
#   hub: [u8; 16],
# ) -> Result<(), rs_rrc_client::Error> {
client
    .send_resource(
        hub,
        Some("bots"),
        "blob",
        vec![0x42; 4096],
        None,
    )
    .await?;
# Ok(())
# }
```

```rust,no_run
use rs_rrc_client::{Event, RrcClient};

# async fn example(
#   runtime: rns_runtime::reticulum::ReticulumHandle,
#   identity: rns_identity::identity::Identity,
#   hub: [u8; 16],
# ) -> Result<(), rs_rrc_client::Error> {
let client = RrcClient::new(runtime, identity);
let mut events = client.subscribe();

client.connect(hub, Some("my-bot")).await?;
client.wait_until_connected(hub, std::time::Duration::from_secs(30)).await?;
client.join(hub, "bots", None).await?;
client.send_message(hub, "bots", "Hello from Rust").await?;

let message = client
    .wait_for_message(
        Some(hub),
        Some("bots"),
        std::time::Duration::from_secs(60),
    )
    .await?;
println!("{}: {}", message.nick.as_deref().unwrap_or("?"), message.body);

while let Ok(event) = events.recv().await {
    if let Event::Message(message) = event {
        println!("event: {}", message.body);
    }
}
# Ok(())
# }
```

## Live compatibility smoke test

With a reachable rsRRCD destination:

```text
cargo run --example live_smoke -- <hub-destination-hash> <rsReticulum-config-dir>
```

The smoke client connects, waits for WELCOME, joins a room, sends a Resource
backed message larger than one packet, waits for the echo, and disconnects.
The adjacent rsRRCD `tests/live_e2e.sh` additionally runs the
`live_reconnect` example through repeated daemon restarts.

## Bot example

A small event-driven bot demonstrates connection readiness, room restoration,
message filtering, WHO, and replies:

```text
cargo run --example bot -- <hub-destination-hash> <rsReticulum-config-dir> <room>
```

It responds to `!ping` and `!who`. Production bots should load a persistent
identity instead of the fresh identity used by this compact example.

## Related projects

- `rsRRC` defines and validates the shared RRC v1 wire format.
- `rsRRCD` is the compatible Rust hub used by the live test suite.
- `rsReticulum` provides Links, Resources, identities, and routing.
- `rsNomadNet` provides the multi-hub Web UI and persistent chat history.
