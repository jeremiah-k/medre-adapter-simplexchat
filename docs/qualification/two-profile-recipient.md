# Two-profile local recipient qualification

Native reply SDK shape, recorded handoff traces and SDK-free restart or
ledger tests are not evidence that an independently controlled recipient
observed a delivery. This tier adds that evidence for the current pinned
source pair: two dedicated native profiles on one host, restricted to one
operator-provided local messaging server, driving the adapter's production
delivery and ingress paths.

## Required cases

1. **Routed group send observed**: a handoff through `SimplexChatAdapter`
   delivery reaches the second profile, which observes the exact plaintext
   on the target group and attributes it to a member captured before any
   observation existed.
2. **Native quote target**: a reply quoting the accepted parent is observed
   by the recipient quoting its own retained parent item with the parent's
   text digest; a missing or wrong quote target cannot qualify.
3. **Restart with continuation**: the owned sender worker process group is
   killed; a fresh worker on the same profile redrives the accepted handoff,
   reuses the identical native reference and submits zero sends; the
   recipient retains exactly one copy.
4. **Admission across a transient worker failure**: while the sender worker
   is down, the recipient sends a group message; after restart the
   production ingress admits it durably through the journaling context,
   whether by recovered history pagination or by live native events.
5. **File transfer with byte identity**: the sender's production delivery
   path stages a retained file and hands it to the native send; the
   recipient's own worker process takes the profile over with the
   attachment seam armed, accepts and completes the transfer through the
   production ingress, and its durable admission records the staged bytes'
   digest and length — the admitted bytes are the sent bytes. A second,
   over-budget file is refused descriptor-only under the recipient's
   attachment budget.

## Required refusals

A positive verdict is impossible when the recipient was not observing, when
a sibling destination received the message, when the ledger identity
disagrees with the recorded send, when an observation attributes a peer
outside the provisioning-time roster, when one native item is observed
twice, when the admitted attachment bytes differ from the staged bytes,
when an over-budget file is not refused descriptor-only, when the recorded
transfer protocol is not the native-XFTP path, or when the record binds
another core, provider or SDK revision.
Revisions are selected explicitly (`--core-commit`, `--provider-commit`);
the harness refuses to run against a different installed core tree, a
provider checkout at another revision, or a provider whose production
source differs from the pinned revision. No "recipient" claim may be based
on a local SDK queue return: every claim is an observation record produced
by the second profile's own worker process.

## Environment and procedure

Use a prepared campaign environment per the hardware lab service
qualification procedure: exact core and provider checkouts, the locked core
environment with an editable provider install, and the pinned official
client SDK verified with `--check-sdk` before any run. Provisioning
(profile creation, local-server restriction, group creation, full-link
invitation and acceptance) is an explicit campaign step performed through
the SDK before the production worker processes take over. Provisioning must
use the server-embedded full connection link; hosted short links are
refused so the network stays on the selected local server. Both profiles
must end up with exactly one enabled server of each kind, the local ones.

### Local messaging server

The server can be a disposable container from the official image on the same
host. The image's entrypoint runs as root and starts an HTTPS site on port 443,
so it is bypassed: the server runs as an unprivileged user, keeps all state in
memory-backed mounts, has no host bind mounts, and publishes one port on host
loopback only. Each container is a fresh server with a new fingerprint; its
state disappears with it.

```shell
SMP_IMAGE="$(docker image inspect simplexchat/smp-server:latest --format '{{index .RepoDigests 0}}')"
docker run -d --name medre-smp-tier \
  --user 65534:65534 \
  --cap-drop ALL \
  --security-opt no-new-privileges \
  --tmpfs /etc/opt/simplex:uid=65534,gid=65534,mode=700 \
  --tmpfs /var/opt/simplex:uid=65534,gid=65534,mode=700 \
  -p 127.0.0.1:5223:5223 \
  --entrypoint /bin/sh "$SMP_IMAGE" -c \
  'smp-server init --yes --disable-store-log --disable-web --ip 127.0.0.1 --no-password >/dev/null 2>&1 \
   && sed -i "s/^port = .*/port = 5223/" /etc/opt/simplex/smp-server.ini \
   && exec smp-server start +RTS -N -RTS'
docker logs medre-smp-tier 2>&1 | grep -E 'Server address|Serving SMP protocol'
docker exec medre-smp-tier cat /etc/opt/simplex/fingerprint
# Save the resolved $SMP_IMAGE digest privately with this campaign's run metadata.
```

`--disable-web` is required: with the web section enabled the server exits for
want of HTTPS credentials. `--disable-store-log` keeps messages in memory, so
nothing is written outside the memory-backed mounts. The `sed` edit leaves only
the unprivileged port, because the generated configuration also lists 443. The
server address is `smp://<fingerprint>=@127.0.0.1`: the fingerprint's base64
padding is stripped and the trailing `=` delimiter is appended once, exactly as
the server's `Server address:` log line prints it. Appending the delimiter to
the padded fingerprint file instead yields a doubled `=` that the native client
refuses. Pass the address as `MEDRE_SIMPLEX_TIER_SERVER`. The harness refuses
non-loopback IPs and hosted HTTPS links. Save the exact `SMP_IMAGE` digest with
the private campaign run; do not use mutable `latest` tags as published proof. Do not add `--privileged`, host networking or a
host bind mount to make this run.

The file-transfer case needs an XFTP server beside the messaging server,
because the pinned SDK's native sender routes group file sends through
XFTP: without one the sent item never leaves `sndStored`. The same
container discipline applies — official image, in-memory state mounts,
unprivileged user, no host binds, one loopback-published port — and the
storage path the configuration names must exist before `xftp-server start`.
The XFTP address carries the base64 fingerprint with its padding retained,
`xftp://<fingerprint>@127.0.0.1:<port>`.

The image resolves to the pinned digest by default; export `XFTP_IMAGE`
to override it for an intentional toolchain refresh.

```shell
XFTP_IMAGE="${XFTP_IMAGE:-simplexchat/xftp-server@sha256:9096b5b6ebb5542dab3bc9762682df21c8bf6143473c4ac9499320361c6e45b8}"
docker run -d --name medre-xftp-tier \
  --user 65534:65534 \
  --cap-drop ALL \
  --security-opt no-new-privileges \
  --tmpfs /etc/opt/simplex-xftp:uid=65534,gid=65534,mode=700 \
  --tmpfs /var/opt/simplex-xftp:uid=65534,gid=65534,mode=700 \
  -p 127.0.0.1:15225:15225 \
  --entrypoint /bin/sh "$XFTP_IMAGE" -c \
  'xftp-server init --disable-store-log --ip 127.0.0.1 --path /var/opt/simplex-xftp/files --quota 10000000000 >/dev/null 2>&1 \
   && mkdir -p /var/opt/simplex-xftp/files \
   && sed -i "s/^port = .*/port = 15225/" /etc/opt/simplex-xftp/file-server.ini \
   && exec xftp-server start +RTS -N -RTS'
docker exec medre-xftp-tier cat /etc/opt/simplex-xftp/fingerprint
# The pinned digest is already the recorded provenance; an override is a
# deliberate toolchain refresh and its digest is saved with the campaign.
```

Pass the address as `MEDRE_SIMPLEX_TIER_XFTP_SERVER`.

```shell
python scripts/qualify_two_profile_recipient.py --check-sdk
MEDRE_SIMPLEX_TIER_SERVER="smp://..." \
MEDRE_SIMPLEX_TIER_XFTP_SERVER="xftp://..." \
MEDRE_SIMPLEX_TIER_CORE_COMMIT="$CORE_COMMIT" \
MEDRE_SIMPLEX_TIER_PROVIDER_COMMIT="$PROVIDER_COMMIT" \
MEDRE_SIMPLEX_TIER_ROOT=/private/campaign-root \
  python -m pytest tests/test_two_profile_recipient.py -m live \
  --junitxml=/private/campaign-root/junit.xml
# After the campaign and its evidence collection finish, tear both
# containers down and record the removal beside the run:
docker rm -f -v medre-smp-tier medre-xftp-tier \
  | tee "$MEDRE_SIMPLEX_TIER_ROOT/teardown.txt"
```

The teardown record names each removed container and its volume flag,
so a retained verdict always has a matching disposable-server teardown
and no campaign container can outlive its evidence unnoticed.

The test prints a unique private `run-*/verdict.json` location. A second,
failed campaign cannot silently inherit a previous success at a shared path.
Do not commit generated verdicts or JUnit artifacts. Version 3 of the verdict
format keeps the version 2 requirements — independently attempted handoff IDs,
a confirmed worker exit, actual worker-boundary send-request counts, and a
fresh post-redrive recipient history observation — and adds the file-transfer
case with its own recipient-side worker lifecycle. Version 2 records remain
valid evidence for the four text cases and are accepted unchanged; version 1
results are refused outright. There is no mechanical version 2 to version 3
upgrade: the file case requires live transfer evidence from a campaign run at
the current version, so upgrading means re-running the campaign with the
current `--template`. The recorded version 2 verdict stays valid for the text
tier it qualified.

The file-transfer case arms each adapter context with a real attachment
seam: enabled policy, bounded transfer permits, and verified content
access. The sender stages under a larger operator budget than the
recipient enforces, and the oversize refusal is measured against the
recipient's budget — the same policy knob an operator would set, exercised
from both sides. The profiles provision only local servers (`smpServers`
for messaging and `xftpServers` for file chunks), and the pinned SDK's
native group send is XFTP-shaped: the sent item leaves `sndStored` only
once an XFTP server carries its encrypted chunks, and the received item's
native `fileProtocol` must read `xftp`; an inline-SMP transfer cannot
qualify because the native sender never selects it for a group
`fileSource` send at the pinned SDK.

The tier fails rather than skips when started without a complete campaign
environment. Raw traces, links, server addresses and profile databases stay
private; the [recorded verdict](../evidence/two-profile-recipient-2026-11-23/README.md)
is content-free.

## Offline verdict gate

`scripts/qualify_two_profile_recipient.py --validate` refuses incomplete,
self-contradictory or foreign-revision records in the default test tier;
the offline gate cannot authenticate observations, only reject records that
disagree with themselves or with the selected revisions. Filling the
template with `true` is not qualification. The gate accepts version 2 and
version 3 records against their own field sets and refuses every other
version. This gate is separate from the older native-quote peer evidence
gate; each evidence format keeps its own record shape and validation.

## Boundaries

The tier covers one execution at the selected revisions on one host. It
does not change receipt, retry or delivery-confirmation semantics; the
adapter's `local_queue` confirmation level remains a native local-queue
fact, and an independent recipient observation recorded here is transport
evidence, not a new product promise or delivery confirmation. Sustained
load, additional peers, hosted relays and later source pairs stay
unqualified until their own campaign and promotion review.
