# MEDRE bridge configuration examples

Copy-and-edit templates for private MEDRE bridge files. Every file is a
complete multi-adapter configuration in the shape `medre run` accepts:
replace the placeholder hosts, rooms, channels, and conversation IDs with
your own values, then validate the private copy with `medre config check`
and `medre routes plan` before starting the bridge.

No file carries secrets or credentials: supply tokens, keys, and seeds
through environment overrides or the provisioning commands in the
[SimpleX Chat setup guide](../docs/setup.md), which walks the stages that
produce real profile, group, and contact IDs. The adapter
[README](../README.md) covers installation and the provisioning journey.

The values are illustrative placeholders — placeholder hosts, sample
channel addresses, sample group and contact IDs — not live endpoints.
Conversation IDs are local to a provisioned profile; run discovery against
your own profile and substitute what it reports. Every file here pairs
SimpleX Chat, so each sets `runtime.adapter_start_timeout_seconds: 120` to
cover the native session's startup budget.

## Choosing an example

Pick the file that names your adapter pair. Multi-adapter files carry one
bidirectional route for every adapter pair in the file; use them as the
reference shape when a bridge spans more than two transports.

## Mesh and off-grid pairs

| File                                                       | Bridge                    | Purpose                                          |
| ---------------------------------------------------------- | ------------------------- | ------------------------------------------------ |
| [meshtastic-simplexchat.yaml](meshtastic-simplexchat.yaml) | Meshtastic ↔ SimpleX Chat | LoRa mesh radio traffic into SimpleX Chat groups |
| [meshcore-simplexchat.yaml](meshcore-simplexchat.yaml)     | MeshCore ↔ SimpleX Chat   | MeshCore radio traffic into SimpleX Chat groups  |
| [bitchat-simplexchat.yaml](bitchat-simplexchat.yaml)       | Bitchat ↔ SimpleX Chat    | Bluetooth mesh chat into SimpleX Chat groups     |
| [lxmf-simplexchat.yaml](lxmf-simplexchat.yaml)             | LXMF ↔ SimpleX Chat       | Reticulum LXMF traffic into SimpleX Chat groups  |

## Privacy and FOSS chat pairs

| File                                                   | Bridge                  | Purpose                                   |
| ------------------------------------------------------ | ----------------------- | ----------------------------------------- |
| [matrix-simplexchat.yaml](matrix-simplexchat.yaml)     | Matrix ↔ SimpleX Chat   | One Matrix room into a SimpleX Chat group |
| [chatmail-simplexchat.yaml](chatmail-simplexchat.yaml) | Chatmail ↔ SimpleX Chat | Chatmail relay into a SimpleX Chat group  |

## Multi-adapter reference configurations

| File                                                                                                       | Adapters                                            | Purpose                                                   |
| ---------------------------------------------------------------------------------------------------------- | --------------------------------------------------- | --------------------------------------------------------- |
| [meshtastic-meshcore-simplexchat.yaml](meshtastic-meshcore-simplexchat.yaml)                               | Meshtastic, MeshCore, SimpleX Chat                  | Two radio transports into one SimpleX Chat profile        |
| [meshtastic-meshcore-bitchat-simplexchat.yaml](meshtastic-meshcore-bitchat-simplexchat.yaml)               | Meshtastic, MeshCore, Bitchat, SimpleX Chat         | Complete route graph across two radios and Bitchat        |
| [matrix-meshtastic-meshcore-bitchat-simplexchat.yaml](matrix-meshtastic-meshcore-bitchat-simplexchat.yaml) | Matrix, Meshtastic, MeshCore, Bitchat, SimpleX Chat | Complete route graph across five transports               |
| [meshtastic-meshcore-bitchat-lxmf-simplexchat.yaml](meshtastic-meshcore-bitchat-lxmf-simplexchat.yaml)     | Meshtastic, MeshCore, Bitchat, LXMF, SimpleX Chat   | Complete route graph across two radios, Bitchat, and LXMF |

## Transport notes

- Bitchat examples depend on the temporary LitChat 0.2.0 headless backend on
  a Linux host with BlueZ; see the
  [Bitchat adapter README](https://github.com/jeremiah-k/medre-adapter-bitchat).
  Native Witchat support is still in development.
- Matrix examples run with `encryption_mode: plaintext` for simplicity. To
  bridge encrypted rooms, follow the
  [Matrix setup guide](https://github.com/jeremiah-k/medre-adapter-matrix/blob/main/docs/setup.md)
  and switch the mode to `e2ee_required`.
- Partner adapter guides:
  [Meshtastic](https://github.com/jeremiah-k/medre-adapter-meshtastic),
  [MeshCore](https://github.com/jeremiah-k/medre-adapter-meshcore),
  [Bitchat](https://github.com/jeremiah-k/medre-adapter-bitchat),
  [LXMF](https://github.com/jeremiah-k/medre-adapter-lxmf),
  [Matrix](https://github.com/jeremiah-k/medre-adapter-matrix),
  [Chatmail](https://github.com/jeremiah-k/medre-adapter-chatmail).
