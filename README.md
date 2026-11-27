# OrderEvents: publish/subscribe PoC with RabbitMQ on Windows

> Documentation aligned with the code on 2026-11-27. Technical statements point to the sources at the
> end of this file ([F1], [F2], …, accessed 2026-11-26) or to the code file or ADR that implements them.
> Anything that could not be verified is marked **NOT VERIFIED**.
> The installer has been built but **never run** in this environment (no administrator rights):
> [chapter 5](#5-installation) describes the behaviour as designed and written in the WiX code.
>
> **About links into `docs/`.** The `docs/` folder (ADRs, support runbook, installer test matrix, plan,
> commit proposals) is **local-only, not in the repository** (see [chapter 10](#10-repository-structure-and-conventions)).
> The ADRs are summarised in [chapter 11](#11-architecture-decisions-summary) and the essential
> support information is in [chapter 12](#12-support-essentials).

## Contents
1. [What it is and why](#1-what-it-is-and-why)
2. [Architecture](#2-architecture)
3. [Glossary](#3-glossary)
4. [Prerequisites and build](#4-prerequisites-and-build)
5. [Installation](#5-installation)
6. [Configuration](#6-configuration)
7. [End-to-end demo](#7-end-to-end-demo)
8. [How to add a consumer](#8-how-to-add-a-consumer)
9. [How to add an event to the contract](#9-how-to-add-an-event-to-the-contract)
10. [Repository structure and conventions](#10-repository-structure-and-conventions)
11. [Architecture decisions (summary)](#11-architecture-decisions-summary)
12. [Support essentials](#12-support-essentials)
13. [Known limits and next steps](#13-known-limits-and-next-steps)
14. [Sources](#sources)

---

## 1. What it is and why

### The scenario
An e-commerce system receives orders. When an order is **created** or **cancelled**, several departments
need to know:

| Event | Who uses it | To do what |
|---|---|---|
| `OrderCreated` | Billing | issue the invoice |
| `OrderCreated` | Shipping | prepare the shipment |
| `OrderCancelled` | Billing, Shipping | issue the credit note / cancel the shipment |
| `OrderCreated`, `OrderCancelled` | Audit | record everything for checks and history |

The **Publisher API** (HTTP service) receives the order and publishes the event once. Each consumer
(Billing, Shipping, Audit) receives **its own copy** and works independently of the others: if Billing
is down, Shipping and Audit keep going, and Billing catches up when it restarts.

### The main requirement: zero event loss
An event accepted by the Publisher API (response `202`) must never be lost, not even if a consumer is
stopped or crashes, or if the broker restarts. For this the PoC combines several mechanisms (details in
[chapter 2](#2-architecture)): durable exchanges and queues, persistent messages, publisher confirms with
mandatory routing, manual ack, at-least-once dead-letter queue, idempotency by `MessageId`.

### What the PoC demonstrates
- Fan-out of an event to several independent consumers, each with its own queue.
- No loss if a consumer is stopped or killed: messages stay in its queue and are consumed when it
  restarts (crash demo, [chapter 7](#7-end-to-end-demo)).
- No duplicate effects when RabbitMQ redelivers a message or the client repeats the request.
- "Poison" messages end up in a DLQ instead of blocking the queue.
- Installation on Windows with a single `OrderEvents.Setup.exe` that also installs Erlang and RabbitMQ.

### What the PoC does NOT demonstrate
- Broker high availability: a single node, no cluster ([chapter 13](#13-known-limits-and-next-steps)).
- Atomicity between "save the order in the database" and "publish the event" (no transactional outbox).
- Production-grade security: no TLS; credentials protected with DPAPI + ACL, not with a vault.
- Guaranteed event ordering.
- Performance / load.

### Why RabbitMQ and not NetMQ/ZeroMQ or an in-memory pub/sub
- **In-memory pub/sub** (.NET events, channels, MediatR…): lives inside a single process. If the process
  stops, in-flight messages disappear; and here the consumers are separate Windows services.
- **NetMQ/ZeroMQ** (XPUB/XSUB pattern): a transport library, with no broker that stores messages. A
  subscriber that is not connected at publish time does not receive the message, and acks and
  redeliveries would have to be written by hand. **NOT VERIFIED** in this session against the official
  ZeroMQ guide.
- **RabbitMQ** already provides: durable queues on disk, a confirmation to the publisher when the message
  is safe [F2], manual ack with automatic redelivery if the consumer dies [F2], dead-lettering [F4],
  quorum queues with a redelivery limit [F3]. It runs as a Windows service [F9].

---

## 2. Architecture

```mermaid
flowchart LR
    Client([HTTP client]) -->|POST /orders<br/>POST /orders/id/cancel| API[OrderEvents.PublisherApi<br/>Windows service]
    API -->|persistent, mandatory<br/>+ publisher confirm| EX{{fanout exchange<br/>orderevents}}

    subgraph Broker["RabbitMQ, vhost orderevents"]
        EX --> QB[(quorum queue<br/>orderevents.billing)]
        EX --> QS[(quorum queue<br/>orderevents.shipping)]
        EX --> QA[(quorum queue<br/>orderevents.audit)]
        DLX{{direct exchange<br/>orderevents.dlx}}
        QB -. dead-letter<br/>routing key billing .-> DLX
        QS -. dead-letter<br/>routing key shipping .-> DLX
        QA -. dead-letter<br/>routing key audit .-> DLX
        DLX --> DQB[(orderevents.billing.dlq)]
        DLX --> DQS[(orderevents.shipping.dlq)]
        DLX --> DQA[(orderevents.audit.dlq)]
    end

    QB -->|manual ack| B[OrderEvents.Billing]
    QS -->|manual ack| S[OrderEvents.Shipping]
    QA -->|manual ack| A[OrderEvents.Audit]
    B --- DBB[(SQLite<br/>data\OrderEvents.Billing\billing.db)]
    S --- DBS[(SQLite<br/>data\OrderEvents.Shipping\shipping.db)]
    A --- DBA[(SQLite<br/>data\OrderEvents.Audit\audit.db)]
```

The names (vhost, exchanges, queues, users, services, paths) are defined only once in
`src/OrderEvents.Contracts` (`Topology`, `ConsumerNames`, `ServiceNames`, `Deployment`); exchange and queue
types and arguments are in `src/OrderEvents.Messaging/Topology/TopologyArguments.cs` (ADR 0002).

### Fan-out
The `orderevents` exchange is of type **fanout**: it copies every message into **all** bound queues and
ignores the routing key [F1]. Each consumer has its own queue `orderevents.<consumer>`, so it receives all
events and consumes them at its own pace.

### Durability: the links in the chain
| Link | What it does | Where |
|---|---|---|
| **Durable** exchanges and queues, queues of type **quorum** | survive a broker restart | [F3], `TopologyArguments` |
| **Persistent** messages | written to disk, not only kept in memory | [F2], `ConfirmingPublisher.cs` |
| **Publisher confirms** + `mandatory` | the broker confirms (`basic.ack`) only when the queues have accepted the message; for quorum queues, after a majority of replicas has accepted it [F2]. The Publisher API answers `202` **only after** the confirm; otherwise `503` | ADR 0011 |
| **Manual ack** | the consumer acks only after saving the side effect; if the process dies before that, the broker puts the message back in the queue [F2] | ADR 0010 |
| **At-least-once DLX/DLQ** | messages that fail go to `orderevents.<consumer>.dlq`. The queues use `x-dead-letter-strategy=at-least-once` and `x-overflow=reject-publish` (required for at-least-once [F3]), with no `max-length` | ADR 0002 |
| **Delivery limit** | `x-delivery-limit=20` on the consumer queues (same as the RabbitMQ 4.x default [F3], but set explicitly); `-1` (disabled) on the DLQs, because a DLQ has no DLX and the broker would drop a message that was inspected too many times | `TopologyArguments.cs` |

### Why each consumer's queue must exist BEFORE publishing
A fanout exchange with no bound queues **drops** messages: according to the official documentation,
messages are lost if no queue is bound to the exchange yet [F1]. For a message that reaches no queue the
broker still sends the publisher confirm [F2]. For this reason:

- the publisher publishes with `mandatory=true`: if no queue receives the message, the broker returns it
  and the Publisher API answers `503` instead of `202` (ADR 0011);
- provisioning creates the queues and bindings of **all** installed consumers **before** the services
  start (in the MSI the provisioning custom action runs before the services start, ADR 0005);
- the publisher does not have the `configure` permission: if the exchange is missing, publishing fails
  instead of creating an empty exchange that would throw everything away (`PermissionRules.cs`);
- a consumer installed later receives only the events published **after** its queue was created
  ([chapter 13](#13-known-limits-and-next-steps)). The queues have no expiry (`x-expires`), so a consumer
  that is stopped for a long time does not lose messages (PLAN §5, ADR 0002; local-only, not in the
  repository).

### At-least-once and idempotency
RabbitMQ guarantees that a message arrives **at least once**: if the consumer dies after processing but
before the ack, the same message comes back (`redelivered` flag) [F2]. So each consumer
(ADR 0012, `SqliteConsumerStore.cs`):

1. opens a transaction on its own SQLite database in `data\<service>\<consumer>.db`;
2. if the `MessageId` is already recorded, it does nothing and acks ("Duplicate … skipped");
3. otherwise it writes, **in the same transaction**, the side effect (invoice, shipment, audit row)
   and the `MessageId`;
4. commits, then acks to the broker.

If the process dies between commit and ack, on redelivery step 2 finds the `MessageId` and does not
repeat the work.

The `MessageId` is **deterministic**: a version 8 UUID computed with SHA-256 from event type + `OrderId`
(RFC 9562, `MessageIds.cs`, ADR 0011). Consequences:
- a client that repeats the request after a `503` **with the same `orderId`** produces the same
  `MessageId`, and the consumers deduplicate it;
- a second `OrderCancelled` for the same order has the same `MessageId` and is treated as a duplicate.

Before calling any handler, the consumer sends to the DLQ the messages it will never be able to process:
missing `MessageId`, unknown event type, invalid JSON (`DeliveryClassifier.cs`). This is why Audit only
records known types, and a message of an unknown type is found in the DLQ.

Other errors are retried in-process with exponential backoff (`Consumer:MaxAttempts`, default 3;
`Consumer:InitialBackoff` 1 s, `Consumer:MaxBackoff` 30 s), then the message goes to the DLQ.
A `PermanentMessageException` sends it to the DLQ immediately (ADR 0010).

**Repeated crashes with prefetch > 1.** If a message crashes the process on every restart, every channel
close increases `x-delivery-count` of **all** unacknowledged messages, including those that were only
prefetched. At the limit of 20 deliveries, up to `PrefetchCount-1` "innocent" messages can also end up in
the DLQ. Nothing is lost (they are in the DLQ and must be republished by hand after fixing the problem);
for risky handlers use `Consumer:PrefetchCount=1` (ADR 0010).

### Ordering NOT guaranteed
With retries, redeliveries and restarted consumers, arrival order is not guaranteed: RabbitMQ keeps
publishing order in the queue, but a consumer can still see messages out of order when others are
requeued [F6], [F2]. Example: an `OrderCancelled` can arrive before its `OrderCreated`. Billing and Shipping
handle this: the cancellation is **parked** (a table of pending cancellations) and applied when the
creation arrives (`BillingHandler.cs`, `ShippingHandler.cs`).

### Burn bundle and MSI: why two packages
- An **MSI** cannot launch other installers in a supported way: nested installations ("concurrent
  installations") are a deprecated Windows Installer feature that Microsoft advises against [F16].
  Erlang and RabbitMQ are distributed as `.exe` (NSIS) installers.
- The **Burn bundle** (`OrderEvents.Setup.exe`, WiX) runs several packages in a chain (`ExePackage`,
  `MsiPackage`, …) [F21]. The actual chain (`src/OrderEvents.Setup/Bundle/Bundle.wxs`, ADR 0001 and 0005):

```mermaid
flowchart LR
    P1[1 Preflight<br/>ports and prerequisites] --> P2[2 BrokerPreUpgrade<br/>backup + stop RabbitMQ<br/>only if upgrade confirmed]
    P2 --> P3[3 Erlang 29.1.3<br/>/S]
    P3 --> P4[4 RabbitMQ 4.4.1<br/>/S /NOSERVICERUN]
    P4 --> P4b[4b OrderEvents.BrokerMarker.msi<br/>only if the bundle installed RabbitMQ]
    P4b --> P5[5 BrokerConfigure<br/>rabbitmq.conf, plugins, feature flags, start<br/>only for a broker installed/upgraded by the bundle]
    P5 --> RB{{rollback boundary}}
    RB --> P6[6 OrderEvents.Package.msi<br/>services + provisioning]
```

Steps 1–5 are permanent: an error there stops the bundle and leaves Erlang/RabbitMQ as they are. An error
in the MSI rolls back only the MSI (files, services, registry, firewall); the broker stays installed and
configured (ADR 0005). The backup before the upgrade happens **before** Erlang is replaced, so that
Erlang is not changed under a running node.

A broker that is **already present and left as it is** (RabbitMQ equal to or newer than the bundled one)
is **never reconfigured or restarted**: the bundle only runs `Preflight`, which checks that the ports
match. `BrokerConfigure` runs only if the bundle installs or upgrades RabbitMQ in this run, or if the
marker `HKLM\SOFTWARE\OrderEvents\Installer\BrokerInstalledByBundle=1` exists. The marker is written by
`OrderEvents.BrokerMarker.msi` when the bundle installed the broker (also in a previous failed attempt).
The same marker decides whether to delete the `guest` user (`Bundle.wxs`).

---

## 3. Glossary

| Term | Plain meaning |
|---|---|
| **Broker** | The server that receives, stores and delivers messages. Here it is RabbitMQ. |
| **Exchange** | The "sorting centre" the publisher sends messages to. It stores nothing: it decides which queues to copy them into [F1]. |
| **Fanout** | Exchange type that copies every message into all bound queues [F1]. |
| **Queue** | The "mailbox" where messages wait for the consumer. Here, one per consumer. |
| **Binding** | The link between an exchange and a queue. Without a binding the queue receives nothing. |
| **Vhost** (virtual host) | A separate space in the same broker, with its own exchanges, queues and permissions [F7]. Here `orderevents`. |
| **Ack / nack** | The consumer's answer: *ack* = "done, you can delete it"; *nack/reject* = "I could not do it" [F2]. |
| **Requeue** | With a nack you can ask to put the message back in the queue (`requeue=true`) or to drop it / send it to the DLX (`requeue=false`) [F2]. |
| **DLX** (dead-letter exchange) | Exchange that receives "dead" messages: rejected without requeue, expired, or over the delivery limit [F4]. Here `orderevents.dlx`. |
| **DLQ** (dead-letter queue) | The queue where failed messages end up, to be analysed. Here `orderevents.<consumer>.dlq`. |
| **Prefetch** | How many unacknowledged messages a consumer may hold at the same time [F5]. Here `Consumer:PrefetchCount`, default 10. |
| **Publisher confirm** | Confirmation the broker sends to the publisher when the message is safe in the queues [F2]. |
| **Mandatory** | Publish flag: if the message reaches no queue, the broker returns it to the publisher instead of silently dropping it [F8]. |
| **Quorum queue** | Replicated, durable queue type; it counts failed deliveries (header `x-delivery-count`) [F3]. |
| **Delivery-limit** | Maximum number of failed deliveries in a quorum queue; beyond it, the message goes to the DLX. Default 20 since RabbitMQ 4.0 [F3]. |
| **Idempotency** | Doing the same operation twice gives the same result as doing it once. General definition, no specific source consulted: **NOT VERIFIED**. RabbitMQ notes that unconfirmed messages can be republished "if it is safe for the application" [F8]: consumer idempotency is what makes it safe. |
| **MSI** | Windows Installer package (`.msi`), installed and modified with `msiexec` [F18]: installs files, services, registry, with rollback. |
| **Feature** (MSI) | A part of an application's functionality that the user recognises and can choose to install separately [F23]. Here: `Core` (mandatory: Publisher API and provisioning), `Billing`, `Shipping`, `Audit`. Selected with `ADDLOCAL` / `REMOVE`. |
| **Burn** | The WiX bootstrapper engine: builds an `.exe` that installs several packages in a chain [F21]. |
| **Bundle** | The `.exe` produced by Burn, here `OrderEvents.Setup.exe`. |
| **ExePackage** | Element of a Burn bundle that runs an `.exe` installer (here Erlang, RabbitMQ and the provisioning tool) [F21]. |

---

## 4. Prerequisites and build

### What you need on the development PC
- **.NET SDK 10.0.302** (pinned in `global.json`, `rollForward: latestFeature`).
- **Docker** with the Linux engine, for the integration tests (Testcontainers) and for the demo broker.
- **Windows PowerShell 5.1** (the one included in Windows) is enough: the scripts in `tools\` are
  compatible with 5.1 and with PowerShell 7. In this environment `pwsh` is not installed, so the commands
  below use `powershell -ExecutionPolicy Bypass -File`.
- WiX does **not** need to be installed: it comes as an SDK/NuGet packages (`WixToolset.Sdk/5.0.2`) during
  the build.

### Build and test
```powershell
dotnet build OrderEvents.sln -c Release
dotnet test OrderEvents.sln            # the integration tests need Docker running
```

### Installer
```powershell
powershell -ExecutionPolicy Bypass -File tools\Get-Prerequisites.ps1      # downloads Erlang and RabbitMQ into prerequisites\, checks size and SHA256
powershell -ExecutionPolicy Bypass -File tools\Build-Installer.ps1        # publishes the 5 exes + MSI + Setup.exe
```
`Build-Installer.ps1`:
1. checks that `src/OrderEvents.Setup/Package/ServiceSids.wxi` matches the services' SIDs;
2. publishes PublisherApi, the three consumers and Provisioning (Release, `win-x64`, self-contained,
   single file) into `artifacts\publish\<Project>\`;
3. builds the MSI, runs `Get-Prerequisites.ps1` and builds the bundle.

Output in `artifacts\installer\`: `OrderEvents.Package.msi`, `OrderEvents.Setup.exe`, `*.wixpdb`.
Options: `-Configuration`, `-SkipPublish` (reuses `artifacts\publish`), `-PackageOnly` (MSI only).
`Get-Prerequisites.ps1` accepts `-Force` (downloads everything again) and `-OutputDirectory`.

The `src/OrderEvents.Setup` projects are **not** in `OrderEvents.sln` (the bundle needs the downloaded
prerequisites). Building does not need administrator rights; running the installer does.
The Erlang and RabbitMQ binaries are not in the repository (`prerequisites/` is in `.gitignore`).

### WiX v5 and licence
The PoC uses **WiX v5.0.2** via NuGet. At tag `v5.0.2` the WiX repository contains only `LICENSE.TXT`
(**MS-RL**); the file `OSMFEULA.txt` appears from tag `v6.0.0` (ADR 0001).
Organisations with annual revenue above 10,000 USD must sponsor the project (Open Source
Maintenance Fee), and WiX v7 requires accepting the EULA [F22].
**Risk**: v5 is no longer the actively maintained line and will not receive new fixes. Before production
a decision is needed (OSMF + current version, or accept the risk) and an assessment of the MS-RL licence
by whoever handles licensing.

### Erlang and RabbitMQ versions: `Versions.props`
`Versions.props` is the **single source** of the prerequisite versions. It is read by MSBuild, the WiX
bundle and `tools\Get-Prerequisites.ps1`.

| Property | Current value |
|---|---|
| `ErlangVersion` | 29.1.3 |
| `RabbitMqVersion` | 4.4.1 |
| `RabbitMqMinErlangVersion` / `RabbitMqMaxErlangMajor` | 27.0 / 29 (Erlang versions compatible with RabbitMQ 4.4.1) |
| `RabbitMqMinUpgradableFrom` | 4.2.0 (4.2.x and 4.3.x can be upgraded to 4.4.x [F12]) |

**How to update the versions**
1. Check the compatibility matrix at <https://www.rabbitmq.com/docs/which-erlang> and the guide
   <https://www.rabbitmq.com/docs/upgrade> [F12]: which versions you can upgrade from; Erlang must be
   upgraded together with RabbitMQ.
2. From the GitHub release page (`erlang/otp`, `rabbitmq/rabbitmq-server`) take the URL, SHA256 and size
   in bytes of the `.exe` files.
3. In `Versions.props` update `*Version`, `*InstallerFile`, `*InstallerUrl`, `*InstallerSha256`,
   `*InstallerSize` and, if they change, `RabbitMqMinErlangVersion`, `RabbitMqMaxErlangMajor`,
   `RabbitMqMinUpgradableFrom`. Also update the comment with the verified date and links.
4. Run `tools\Get-Prerequisites.ps1` again (it fails if hash or size do not match) and then
   `tools\Build-Installer.ps1`.
5. Update ADR 0007 and `docs/installer-test-matrix.md` (both local-only, not in the repository).

---

## 5. Installation

> You need an **administrator** account. None of the scenarios in `docs/installer-test-matrix.md`
> (local-only, not in the repository) has been run (no admin, no VM or Windows Sandbox): what follows is
> the behaviour written in the WiX code, not yet tested.

### Interactive installation
Run `OrderEvents.Setup.exe`. The **Options** page (ADR 0006) contains:

| Field | Default | Notes |
|---|---|---|
| Install folder (`InstallFolder`) | `C:\Program Files\OrderEvents` | binaries only; config, logs, data and secrets live in `%ProgramData%\OrderEvents` |
| **AMQP port** (`AMQPPORT`) | 5672 | broker port used by all services |
| **Management port** (`MANAGEMENTPORT`) | 15672 | RabbitMQ dashboard and HTTP API; only on `127.0.0.1` if the broker is installed by the bundle |
| **HTTP API port** (`HTTPPORT`) | 5080 | Publisher API port; unrelated to RabbitMQ |
| Consumers (`INSTALLBILLING`, `INSTALLSHIPPING`, `INSTALLAUDIT`) | all ticked | can be changed later |
| Open firewall (`OPENFIREWALL`) | no | with `1`: writes `ListenAnyAddress=true` in `installer.ini` (the Publisher API listens on all interfaces) and creates an inbound rule limited to the Publisher API exe, the HTTP API port and the local subnet. With `0` it writes `false` back. The Publisher API has no authentication and no TLS: open it only on a trusted subnet ([chapter 13](#13-known-limits-and-next-steps)) |

The three ports must be numbers between 1 and 65535 and all different; the `Preflight` step also checks
that they are free (exit code 3). On upgrade the UI is pre-filled with the values of the previous
installation.

The **Install** page shows the Erlang/RabbitMQ versions found. If they need to be upgraded, a warning and
the **upgrade confirmation** checkbox (`BROKERUPGRADE_CONFIRMED`) appear: without the tick the broker
packages are skipped and the MSI stops with "upgrade was not confirmed. Nothing was changed".

### Silent installation (bundle)
```powershell
.\OrderEvents.Setup.exe /quiet /log C:\temp\setup.log `
  AMQPPORT=5672 HTTPPORT=5080 MANAGEMENTPORT=15672 `
  INSTALLBILLING=1 INSTALLSHIPPING=1 INSTALLAUDIT=1 `
  OPENFIREWALL=0 BROKERUPGRADE_CONFIRMED=0
```
- Variable names are case-insensitive; you can add `InstallFolder="D:\OrderEvents"`.
- Variables not passed take the value of the previous installation, otherwise the default.
- In silent mode nobody can tick the confirmation: if Erlang/RabbitMQ need to be upgraded you need
  `BROKERUPGRADE_CONFIRMED=1`, otherwise the setup stops immediately with a message and **changes nothing**.
- Without `/log`, the bundle log goes to `%TEMP%\OrderEvents.Setup_<yyyyMMddHHmmss>.log`, with one log per
  package next to it (`Bundle.wxs`, `Log` element).

### MSI only (Erlang and RabbitMQ already installed)
```powershell
msiexec /i OrderEvents.Package.msi ADDLOCAL=Core,Billing AMQPPORT=5672 /l*v install.log
```
`/l*v` writes the full log, verbose included [F18]. The MSI refuses to install if the `RabbitMQ` Windows
service does not exist. If `ADDLOCAL` is not passed, the consumers are chosen from
`INSTALLBILLING/INSTALLSHIPPING/INSTALLAUDIT` (default `1`: all).

### Erlang and RabbitMQ already on the machine
Bundled versions: **Erlang 29.1.3**, **RabbitMQ 4.4.1**. The bundle reads the installed versions from
Programs and Features, in the **32-bit** registry view (`Bitness="always32"`), because both upstream
installers are 32-bit NSIS (ADR 0007). RabbitMQ is installed with `/S /NOSERVICERUN` and started only after
configuration (`broker-configure`).

```mermaid
flowchart TD
    S[Start Setup.exe] --> R{RabbitMQ installed?}
    R -- "yes, >= 4.4.1" --> KEEP[RabbitMQ and Erlang not touched<br/>neither reconfigured nor restarted<br/>never downgraded]
    R -- "yes, < 4.2.0" --> FAIL[stop with message<br/>no changes]
    R -- "RabbitMQ service with no entry<br/>in Programs and Features" --> FAIL
    R -- "no, or 4.2.x / 4.3.x" --> E{Erlang}
    E -- "newer than 29.x" --> FAIL
    E -- "missing" --> EI[install Erlang 29.1.3]
    E -- "27.0 - 29.x" --> EK[Erlang kept]
    E -- "older than 27.0" --> UC
    EI --> RI
    EK --> RI{RabbitMQ}
    RI -- missing --> RNEW[install RabbitMQ 4.4.1]
    RI -- "4.2.x / 4.3.x" --> UC{upgrade confirmed?}
    UC -- no --> FAIL
    UC -- yes --> UP[broker-pre-upgrade: backup + stop<br/>then install the new versions]
    KEEP --> PRE[preflight only:<br/>ports must match] --> MSI[OrderEvents.Package.msi]
    RNEW --> CONF[broker-configure]
    UP --> CONF
    CONF --> MSI
```

- If it is missing, it is installed. If it is there and compatible, it is left as it is. **Never a
  downgrade**: RabbitMQ does not officially support downgrades [F12].
- The upgrade happens only if the path is supported (from 4.2.x/4.3.x to 4.4.x [F12]) **and** confirmed.
  First `broker-pre-upgrade` enables the stable feature flags, stops RabbitMQ and copies the data
  directory into `%ProgramData%\OrderEvents\broker-backup`, as the guide recommends [F12].
- With an Erlang that is too old, OTP 29.1.3 is installed next to the existing one (which of the two
  RabbitMQ uses must be checked, scenario 3 of the test matrix: **NOT VERIFIED**).
- A pre-existing broker left as it is will not be reconfigured: the AMQP and management ports passed to
  the setup must be **the ones the broker already listens on** (`Preflight` checks this). Management on
  `127.0.0.1` and the other `broker-configure` settings therefore apply only to a broker installed or
  upgraded by the bundle.
- The `guest` user is deleted (`--disable-guest`) **only** if the broker was installed by the bundle
  (`BrokerInstalledByBundle` marker).
- The broker is **never uninstalled** by OrderEvents (`Permanent` packages). The backup in
  `broker-backup` is readable only by SYSTEM and Administrators and is never deleted.

### Adding or removing consumers after installation
- **Programs and Features → OrderEvents** (the MSI entry) **→ Change**: the feature tree opens. The bundle
  entry only offers Repair/Uninstall.
- From the command line (administrator), using the ProductCode saved by the installer:
```powershell
$pc = (Get-ItemProperty HKLM:\SOFTWARE\OrderEvents\Installer).ProductCode
msiexec /i $pc ADDLOCAL=Shipping /qn /l*v C:\temp\add-shipping.log
msiexec /i $pc REMOVE=Audit /qn /l*v C:\temp\remove-audit.log
```
Provisioning runs again every time with the updated list and `--remove-unselected`: the queue of a removed
consumer is deleted **only if it is empty and has no consumers attached**. If it contains messages it is
kept (the tool log says so) and the messages are not lost; the installer never passes `--force` (ADR 0005).

### Upgrading OrderEvents
Run the new `OrderEvents.Setup.exe`. It is a *major upgrade* (`MigrateFeatures="no"`): the services are
stopped and reinstalled with the same consumers already present; ports and folder come from the previous
installation, but a value passed on the command line (also `InstallFolder` / `INSTALLFOLDER`) wins.
`installer.ini` is rewritten; `override.json`, `data\` and `secrets\` are not touched.
During the upgrade the Publisher API is stopped (clients get a connection error and must retry);
messages already in the queues stay there and are consumed on restart (ADR 0009).

### Uninstall
Uninstall from the bundle: the MSI entry in Programs and Features has no "Remove" (the MSI sets
`ARPNOREMOVE`).
```powershell
.\OrderEvents.Setup.exe /uninstall /quiet /log C:\temp\uninstall.log
.\OrderEvents.Setup.exe /uninstall /quiet REMOVEDATA=1 /log C:\temp\uninstall.log
.\OrderEvents.Setup.exe /uninstall /quiet REMOVEDATA=1 REMOVESECRETS=1 /log C:\temp\uninstall.log
```
- Removes services, binaries and Event Log sources.
- What stays in `%ProgramData%\OrderEvents` (ADR 0009):

| Property | Deletes |
|---|---|
| none (default) | nothing |
| `REMOVEDATA=1` | `config`, `logs`, `data` |
| `REMOVEDATA=1 REMOVESECRETS=1` | also `secrets` (all `.cred` files) |
| — | `broker-backup` is never deleted |

- Why the secrets stay: Erlang/RabbitMQ and the `orderevents-*` users stay on the broker, and `guest` may
  have been deleted. Without `orderevents-admin.cred` a reinstall fails with exit 5 (authentication);
  after `REMOVESECRETS=1` you need the support procedure
  `provision --admin-user <user> --admin-password-env <VARIABLE>`.
- It **never removes** Erlang, RabbitMQ or the objects on the broker (vhost, users, queues, messages).

### Installation logs and exit codes
| Log | Where |
|---|---|
| Bundle | path passed with `/log`; otherwise `%TEMP%\OrderEvents.Setup_<date>.log`, with the individual package logs next to it |
| MSI | path passed with `/l*v` |
| Provisioning tool | `%ProgramData%\OrderEvents\logs\OrderEvents.Provisioning\provisioning-<date>.json` (and the console, which ends up in the bundle/MSI log) |

| Code | Meaning [F17] |
|---|---|
| 0 | completed successfully |
| 3010 | success, but a restart is required |
| 1641 | success, the installer started the restart |
| 1602 | cancelled by the user |
| 1603 | fatal error (e.g. provisioning failed: MSI rollback). In the MSI log, search for `return value 3` |
| 1618 | another installation is already in progress |
| 1638 | another version of the product is already installed |

```powershell
$p = Start-Process .\OrderEvents.Setup.exe -ArgumentList '/quiet','/log','C:\temp\setup.log' -Wait -PassThru
$p.ExitCode
```
The provisioning tool exit codes are in [chapter 12](#12-support-essentials) and in the
[support runbook](docs/support-runbook.md) (local-only, not in the repository).

---

## 6. Configuration

### Where it is
Root: `%ProgramData%\OrderEvents` (can be moved with the environment variable `ORDEREVENTS_ROOT`, used by
tests and the demo).

| Path | Who writes it | Can it be edited? |
|---|---|---|
| `config\installer.ini` | the installer (rewritten on every install/upgrade) | **No**: changes are lost |
| `config\override.json` | support (administrators only: the folder has a protected ACL) | **Yes**: the installer never touches it |
| `secrets\<user>.cred` | provisioning | **No**: encrypted, never by hand |
| `logs\<service>\` | the services | read only |
| `data\<service>\` | the consumers (SQLite) | **No** |

### Load order (last one wins)
```mermaid
flowchart LR
    A[appsettings.json<br/>next to the exe] --> B[config\installer.ini] --> C[config\override.json<br/>reloaded on change] --> D[environment variables<br/>ORDEREVENTS_*] --> E[command line]
```
(`OrderEventsHostingExtensions.AddConfigurationSources`, ADR 0009.)

### Main keys
```ini
[RabbitMq]
Host=localhost
AmqpPort=5672
ManagementPort=15672
VirtualHost=orderevents
[PublisherApi]
HttpPort=5080
```

| Key | Default | Notes |
|---|---|---|
| `PublisherApi:ListenAnyAddress` | `false` | `false` = the Publisher API listens only on localhost. Written by the installer in `installer.ini` (`true` with `OPENFIREWALL=1`); to change it, run the setup again with `OPENFIREWALL=1`/`0`, so the firewall rule and the listening address stay aligned |
| `PublisherApi:ShutdownTimeoutSeconds` | 30 | time given to in-flight requests when the service stops (1–300) |
| `shutdownTimeoutSeconds` (top-level key, consumers) | 30 | consumer shutdown time (in each consumer's `appsettings.json`) |
| `Publisher:MaxAttempts` / `AttemptTimeout` | 3 / 10 s | publisher attempts before the `503` |
| `Publisher:ChannelWaitTimeout` | 10 s | maximum wait for the publishing channel (shared, one publish at a time) before the attempt is considered failed |
| `Consumer:PrefetchCount` | 10 | use `1` for a handler that may crash the process (see [chapter 2](#at-least-once-and-idempotency)) |
| `Consumer:MaxAttempts` / `InitialBackoff` / `MaxBackoff` | 3 / 1 s / 30 s | in-process retry, then DLQ |
| `LogFiles:RetainedDays` / `LogFiles:FileSizeLimitBytes` | 30 / 100 MB | log file rotation |
| `RabbitMq:UserName`, `RabbitMq:Password` | empty | **development/test only**; in production the password comes from the `.cred` file |
| `Billing:SimulateCrashOnOrderAmount` | empty | **demo only** ([chapter 7](#7-end-to-end-demo)) |
| `Shipping:SimulateTransientFailures` | 0 | **demo only** |

Environment variables: prefix `ORDEREVENTS_`, sections separated by a double underscore, for example
`ORDEREVENTS_RabbitMq__AmqpPort=5673`.

### Changing a port
- **HTTP API port**: in `override.json` `{"PublisherApi": {"HttpPort": 5081}}`, then
  `Restart-Service OrderEvents.PublisherApi`. If the firewall had been opened, the rule stays on the old
  port: it is better to change the port by running the setup again (see below).
- **AMQP port**: must be **the same** one RabbitMQ listens on. Changing it only in the services is not
  enough: the broker must be reconfigured too.
  - Broker installed by the bundle: run `OrderEvents.Setup.exe` again with the new port (`AMQPPORT=5673`);
    it runs `broker-configure` again, rewrites `installer.ini` and redoes provisioning.
  - Pre-existing broker: the setup does **not** reconfigure it. First whoever manages the broker changes
    the port, then the setup is run again with the same port (`Preflight` checks that it matches).
  - Alternatively with the MSI:
  `msiexec /i $pc AMQPPORT=5673 REINSTALL=ALL REINSTALLMODE=omus /qn /l*v C:\temp\port.log`
  (**NOT VERIFIED** that `omus` rewrites `installer.ini`, scenario 9e of the test matrix).

### Changing the log level without recompiling
`%ProgramData%\OrderEvents\config\override.json`:
```json
{
  "Serilog": {
    "MinimumLevel": {
      "Default": "Debug",
      "Override": { "Microsoft": "Warning" }
    }
  }
}
```
`override.json` is reloaded when it changes, but whether Serilog applies the new level without a restart
is **NOT VERIFIED**: restart the service (`Restart-Service OrderEvents.Billing`) to be sure.

### Broker credentials
- Each service has its own RabbitMQ user (`orderevents-publisher`, `orderevents-billing`, …) with minimal
  permissions (`PermissionRules.cs`, ADR 0003); `orderevents-admin` is used only by provisioning.
  The `guest` user is not used: RabbitMQ restricts it to localhost and advises against the default user in
  production [F7].
- The passwords are in `secrets\<user>.cred`, encrypted with DPAPI (machine scope) and protected by an ACL
  that grants read access only to the service account (`NT SERVICE\<service>`), SYSTEM and Administrators
  (`CredentialStore.cs`, ADR 0004).
- **Do not edit them by hand.** To regenerate them, run provisioning again from an administrator prompt,
  listing **only the installed consumers** (with `--accounts service`, the default, a consumer without a
  Windows service makes the command fail with exit 2 and its name in the message):
```powershell
& "C:\Program Files\OrderEvents\Provisioning\OrderEvents.Provisioning.exe" provision --consumers billing,shipping,audit
```
  Ports and host come from `config\installer.ini` if you do not pass them (order: command line →
  `ORDEREVENTS_*` variables → `installer.ini` → defaults; `CommandLine.cs`).
- For the dashboard, support uses a personal `monitoring` user created with `support-user`
  ([chapter 12](#12-support-essentials); details in section 1.4 of the
  [support runbook](docs/support-runbook.md), local-only, not in the repository).

---

## 7. End-to-end demo

### On the development PC, with the script (recommended)
No installer and no administrator rights needed:
```powershell
powershell -ExecutionPolicy Bypass -File tools\Invoke-Demo.ps1
powershell -ExecutionPolicy Bypass -File tools\Invoke-Demo.ps1 -Orders 10 -OrdersWhileDown 20 -Recreate
```
Parameters: `-Orders` (default 3), `-OrdersWhileDown` (default 5), `-HttpPort`, `-AmqpPort`,
`-ManagementPort`, `-Recreate` (recreates the broker container), `-SkipBuild`.

What it does:
1. starts (or reuses) the Docker broker with `tools\Start-DemoBroker.ps1` and configures it;
2. builds the solution and starts PublisherApi, Billing, Shipping and Audit as console processes with
   `ORDEREVENTS_ROOT=artifacts\demo`;
3. **fan-out**: publishes N orders and checks that every consumer has processed every `MessageId`;
4. **crash**: kills Billing (`Stop-Process -Force`, no orderly shutdown), publishes M orders, shows that
   `orderevents.billing` holds them, restarts Billing and checks that it catches up without duplicates;
5. **crash during processing**: restarts Billing with
   `ORDEREVENTS_Billing__SimulateCrashOnOrderAmount=42.00`, publishes an order of 42.00; Billing dies
   before commit and ack, is restarted, the message is redelivered and processed only once;
6. stops the processes (the container stays: `docker rm -f orderevents-demo` to remove it).

The demo reported "DEMO PASSED" on 2026-11-27.

The evidence comes from the services' CLEF logs (lines `Processed {EventType} {MessageId} …`), from the
output of the provisioning `status` command and from `OrderEvents.Consumer.Audit.exe --report`.
Exit code: 0 = all checks passed, 1 = at least one check failed.

### The demo broker
`tools\Start-DemoBroker.ps1` starts `rabbitmq:<major.minor>-management` (version from `Versions.props`)
with the AMQP and management ports bound only to `127.0.0.1`. The initial administrator password is
random and is neither printed nor written to a file, but it stays in the container configuration and is
visible with `docker inspect`: acceptable only for the demo. It then runs
`provision --accounts current-user`: the `.cred` files in `artifacts\demo\secrets` are readable by the
current user.
Parameters: `-AmqpPort`, `-ManagementPort`, `-Consumers`, `-ContainerName` (default `orderevents-demo`),
`-DemoRoot`, `-Recreate`.

### By hand, step by step
```powershell
powershell -ExecutionPolicy Bypass -File tools\Start-DemoBroker.ps1
dotnet build OrderEvents.sln -c Release
$env:ORDEREVENTS_ROOT = "$PWD\artifacts\demo"
# one terminal per service, each with the same ORDEREVENTS_ROOT:
.\src\OrderEvents.PublisherApi\bin\Release\net10.0\win-x64\OrderEvents.PublisherApi.exe
.\src\OrderEvents.Consumer.Billing\bin\Release\net10.0\win-x64\OrderEvents.Consumer.Billing.exe
.\src\OrderEvents.Consumer.Shipping\bin\Release\net10.0\win-x64\OrderEvents.Consumer.Shipping.exe
.\src\OrderEvents.Consumer.Audit\bin\Release\net10.0\win-x64\OrderEvents.Consumer.Audit.exe
```

Publish an order:
```powershell
$body = @{ customerId = 'C-001'; amount = 49.90; currency = 'EUR' } | ConvertTo-Json
$r = Invoke-RestMethod -Method Post -Uri http://localhost:5080/orders -ContentType 'application/json' `
       -Headers @{ 'X-Correlation-Id' = 'demo-001' } -Body $body
$r   # orderId, messageId, correlationId
```

Cancel it:
```powershell
$cancel = @{ reason = 'customer request' } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "http://localhost:5080/orders/$($r.orderId)/cancel" -ContentType 'application/json' -Body $cancel
```

| API | Body | Responses |
|---|---|---|
| `POST /orders` | `customerId` (required, max 64), `amount` (> 0, max 1,000,000), `currency` (3 upper-case letters, ISO 4217), `orderId` (optional GUID; generated if missing) | `202` with `{orderId, messageId, correlationId}` (no `Location` header); `400` (validation) or `415` (content type) in ProblemDetails format; `503` + `Retry-After: 5` if the broker did not confirm |
| `POST /orders/{id}/cancel` | `reason` (required, max 256) | as above |
| `GET /health` | | `200` `{status: "Healthy", broker}` or `503` `{status: "Unhealthy", …}` |

The `X-Correlation-Id` header (1–128 visible ASCII characters) is propagated as the AMQP correlation-id;
if it is missing one is generated, and it is returned in every response. After a `503`, repeat the request
**with the same `orderId`** (the one in the response body): the consumers deduplicate it.

Checks:
```powershell
Get-Content "$env:ORDEREVENTS_ROOT\logs\OrderEvents.Billing\*.clef" | ConvertFrom-Json |
  Where-Object { $_.'@mt' -like 'Processed*' } | Select-Object '@t', EventType, MessageId
.\src\OrderEvents.Consumer.Audit\bin\Release\net10.0\win-x64\OrderEvents.Consumer.Audit.exe --report --last 5
```

### Demo switches (never in production)
- `Billing:SimulateCrashOnOrderAmount`: on the **first** delivery of an `OrderCreated` with that amount,
  Billing writes the invoice and terminates the process (`Environment.FailFast`) **before the commit**. The
  broker redelivers the message and the restarted Billing issues the invoice only once. It is read only at
  startup: turning it on or off requires a restart.
- `Shipping:SimulateTransientFailures`: number of simulated errors per message before success, to show
  retry and backoff. It must be **lower** than `Consumer:MaxAttempts`, otherwise every message goes to the
  DLQ. It can be changed in `override.json` without a restart.

### On an installed machine
```powershell
Stop-Service OrderEvents.Billing
# ...publish 5 orders as above: the orderevents.billing queue grows...
Start-Service OrderEvents.Billing
Get-ChildItem "$env:ProgramData\OrderEvents\logs\OrderEvents.Billing" | Sort-Object LastWriteTime | Select-Object -Last 1 |
  Get-Content -Tail 20
```

---

## 8. How to add a consumer

Example: new consumer `loyalty`.

1. **Name**: must match `[a-z0-9-]+` (`Topology.IsValidConsumerName`).
2. **Project**: copy `src/OrderEvents.Consumer.Audit` to `src/OrderEvents.Consumer.Loyalty`, rename project
   and namespace, add it to `OrderEvents.sln`. Write **only the handler** (`IEventHandler`): ack, retry,
   DLQ and deduplication are already done by `OrderEvents.Messaging`
   (`builder.AddOrderEventsDefaults(ServiceNames.Loyalty)` +
   `services.AddOrderEventsConsumer<LoyaltyHandler>(ConsumerNames.Loyalty)`). The side effect must be
   written in the SQLite transaction you receive in the context; handle out-of-order events (see Billing).
3. **Contracts** (`src/OrderEvents.Contracts`):
   - `ConsumerNames`: `public const string Loyalty = "loyalty";` and add it to `All`;
   - `ServiceNames`: `public const string Loyalty = "OrderEvents.Loyalty";` and the case in `ForConsumer`.
4. **Provisioning**: `ConsumerNames.All` is the list of known consumers; `provision --consumers …,loyalty`
   creates the queue `orderevents.loyalty`, the DLQ `orderevents.loyalty.dlq`, the bindings, the user
   `orderevents-loyalty` with the `PermissionRules.Consumer` permissions and the `.cred` file. Add the tests
   in `tests/OrderEvents.Provisioning.UnitTests`.
5. **WiX installer** (`src/OrderEvents.Setup`):
   - `Package.wxs`: new `Feature Id="Loyalty"` under `Core`, property `INSTALLLOYALTY` and its translation
     into `ADDLOCAL`/`REMOVE`, the name in the `--consumers` list of the `OeProvision` custom action;
   - `Services.wxs`: `ServiceInstall`/`ServiceControl` for `OrderEvents.Loyalty` (account
     `NT SERVICE\OrderEvents.Loyalty`, dependency on `RabbitMQ`), `util:EventSource`, folders
     `logs\OrderEvents.Loyalty` and `data\OrderEvents.Loyalty` with `PermissionEx Sddl`;
   - `ServiceSids.wxi` and `SddlRoot` in `Core.wxs`: SID of the new service
     (`sc.exe showsid OrderEvents.Loyalty`; `Build-Installer.ps1` checks it again);
   - `Bundle.wxs` and theme: variable `INSTALLLOYALTY`, checkbox on the Options page, `MsiProperty` and the
     search for the feature state for upgrades;
   - `tools\Build-Installer.ps1`: the project in the list to publish.
6. **Tests**: unit tests of the handler (see `tests/OrderEvents.Consumer.*.Tests`); an integration test that
   publishes an event and sees it arrive.
7. **Documentation**: this README (consumer tables, silent install), the support runbook and
   `docs/installer-test-matrix.md` (both local-only, not in the repository).

Remember: the new consumer receives only the events published **after** its queue is created.

---

## 9. How to add an event to the contract

1. **Record** in `src/OrderEvents.Contracts/Events.cs`, implementing `IOrderEvent`:
   ```csharp
   public sealed record OrderShipped(Guid OrderId, string TrackingCode, DateTimeOffset ShippedAt) : IOrderEvent;
   ```
2. **Versioned type** in `EventTypes.cs`: constant `orderevents.order-shipped.v1` and an entry in the
   `ByName` dictionary.
3. **Serialization**: add `[JsonSerializable(typeof(OrderShipped))]` to `EventJsonContext` in
   `EventJson.cs` (UTF-8 JSON, camelCase, generated at compile time).
4. **MessageId**: it is computed from event type + `OrderId` (`MessageIds.cs`), so the assumption "at most
   one event of that type per order" applies. If the new event can repeat for the same order (e.g. several
   partial shipments), define a key that distinguishes each occurrence (ADR 0011).
5. **Handler**: update the consumers concerned. Careful: a type unknown to a consumer goes **to the DLQ
   before any handler** (`DeliveryClassifier`). So consumers that must ignore the new event still have to
   be updated (new contracts + a handler that does nothing) **before** it is published.
6. **Tests** for round-trip serialization.

**Compatibility rules**
- Only **additive** changes (a new optional field) are allowed on an existing type: old consumers ignore it.
- Renaming or removing a field, or changing its type, is a **breaking change**: create a new type
  (`...v2`) and publish both versions until all consumers are updated.
- Never change the names in `Topology` or the `MessageIds` namespace: they are breaking changes for
  installed systems.

---

## 10. Repository structure and conventions

### What is versioned and what is local-only
- **Versioned** (what a fresh clone contains): the code (`src/`, `tests/`, solution and props files),
  `tools/` and this README.
- **Local-only**: `docs/` contains ADRs, the support runbook, the installer test matrix, the plan and
  commit proposals. The directory is excluded via `.git/info/exclude`. Links to `docs/` require a local copy.

| Path | Content |
|---|---|
| `OrderEvents.sln`, `Directory.*.props`, `Versions.props`, `global.json` | solution and versions |
| `src/OrderEvents.Contracts` | events, broker/service/path names |
| `src/OrderEvents.Messaging`, `tests/OrderEvents.Messaging.UnitTests`, `tests/OrderEvents.IntegrationTests` | publisher/consumer library, credentials |
| `src/OrderEvents.Provisioning`, `tests/OrderEvents.Provisioning.UnitTests` | provisioning CLI |
| `src/OrderEvents.PublisherApi`, `src/OrderEvents.Consumer.*`, `tests/OrderEvents.PublisherApi.Tests`, `tests/OrderEvents.Consumer.*.Tests` | services and their tests |
| `src/OrderEvents.Setup`, `tools/Get-Prerequisites.ps1`, `tools/Build-Installer.ps1`, `docs/installer-test-matrix.md` (local-only) | installer |
| `tools/Start-DemoBroker.ps1`, `tools/Invoke-Demo.ps1` | demo |
| `docs/` (local-only), `README.md` | documentation |
| `docs/adr/` (local-only) | architecture decisions |
| `docs/PLAN.md`, `docs/COMMIT_PROPOSALS.md` (local-only) | plan and commit proposals |

### Conventions
- Everything in **English**: code, names, comments, logs, README, ADRs and runbook.
- Logging with `ILogger` + Serilog and **message templates** with named properties, never interpolation
  (`CA2254` is a build error). Real example (`ConsumerHostedService.cs`):
  `"Processed {EventType} {MessageId} for order {OrderId} at attempt {Attempt}"`.
  Recurring properties: `Service`, `MessageId`, `CorrelationId`, `Queue`, `DeliveryTag`, `RetryCount`.
- RabbitMQ.Client 7.x (async API).
- Use **Conventional Commits** format in English. Proposals are kept in the local
  [docs/COMMIT_PROPOSALS.md](docs/COMMIT_PROPOSALS.md).

### Architecture decisions
ADR index: [docs/adr/README.md](docs/adr/README.md) (local-only, not in the repository). Summary in
[chapter 11](#11-architecture-decisions-summary).

---

## 11. Architecture decisions (summary)

One line per ADR: the decision and its key consequence. The full ADRs (options, sources, verifications)
are in `docs/adr/` (local-only, not in the repository). Several ADRs are still in "proposed" status.

| ADR | Decision | Key consequence |
|---|---|---|
| 0001 Burn bundle + MSI | Two WiX 5.0.2 artefacts: `OrderEvents.Package.msi` (services, folders, ACLs, `installer.ini`, provisioning) and `OrderEvents.Setup.exe` (Burn chain that also installs Erlang/RabbitMQ), plus the small permanent `OrderEvents.BrokerMarker.msi`; all outside `OrderEvents.sln`, built with `tools\Build-Installer.ps1`. | The two must be versioned together; `Setup.exe` is about 346 MB; WiX v5 no longer receives fixes and the licence must be assessed before commercial use. |
| 0002 Broker topology and permissions | One definition in `TopologyArguments`: fanout `orderevents`, direct `orderevents.dlx`, one quorum queue per consumer (`x-delivery-limit=20`, at-least-once dead-lettering, `reject-publish`, no `max-length`) and a DLQ with `x-delivery-limit=-1`; only provisioning creates exchanges; least-privilege users per service; queues only for selected consumers. | Queue arguments cannot be changed without recreating the queue; a `max-length` policy added by hand would make the publisher get nacks (forbidden); a consumer enabled later gets no replay. |
| 0003 Provisioning channel | Provisioning uses the RabbitMQ management HTTP API (read state → plan → apply → verify), with `rabbitmqctl`/`rabbitmq-plugins` only for plugins and feature flags; `--remove-unselected` deletes a queue only if it is empty and has no consumers. | Requires the management plugin and an `administrator` user (`orderevents-admin`); a consumer user can technically publish to another consumer's DLQ (accepted risk). |
| 0004 Credentials | One `secrets\<user>.cred` file per user, encrypted with DPAPI LocalMachine and protected by an ACL (reader = `NT SERVICE\<service>`); random 48-character passwords, never logged; personal read-only `support-user` (`monitoring` tag) for the dashboard. | Any machine administrator can read all passwords (DPAPI LocalMachine is not a vault); `.cred` files restored on another machine cannot be decrypted, so run `provision` again. |
| 0005 Chain and rollback | Chain Preflight → BrokerPreUpgrade → Erlang → RabbitMQ → BrokerMarker → BrokerConfigure → rollback boundary → MSI; all broker steps are permanent; provisioning runs as an MSI custom action after the services are installed, without a rollback action (it is idempotent and non-destructive). | An MSI failure rolls back only the MSI; Erlang/RabbitMQ stay installed and configured; a pre-existing broker is never changed without explicit consent. |
| 0006 Installer UI | Standard WiX bootstrapper UI with a custom theme: Options page (folder, three ports, consumers, firewall), Install page with the upgrade confirmation checkbox; every variable can be overridden from the command line. | No custom UI code to maintain, but no live port validation; the UI rendering has never been seen (**NOT VERIFIED**). |
| 0007 Version detection and upgrade policy | Detect Erlang/RabbitMQ in Programs and Features (32-bit view); install if missing, keep if compatible, upgrade only from 4.2.x/4.3.x and only with confirmation, fail otherwise; never downgrade, never uninstall the broker. | RabbitMQ data and configuration stay in the installing administrator's `%APPDATA%` (`RABBITMQ_BASE`), which is a risk if another account upgrades later. |
| 0008 Windows service accounts | Services run as virtual accounts `NT SERVICE\<name>`, auto start, depend on `RabbitMQ`, restart after the 1st and 2nd failure (60 s); folder ACLs set with protected SDDL using service SIDs; owner checks against `%ProgramData%` squatting; self-contained single-file binaries. | Each exe is about 76–103 MB and a .NET runtime security update needs a new product build; creating the services without a password is **NOT VERIFIED** on a real machine. |
| 0009 Configuration | The installer writes `config\installer.ini` (rewritten each time); support edits only `config\override.json` (never touched by the installer); installer properties are remembered in `HKLM\SOFTWARE\OrderEvents\Installer`; uninstall keeps data unless `REMOVEDATA=1` / `REMOVESECRETS=1`. | An upgrade does not lose events (messages wait in the queues) but the Publisher API is down during it; changing a port means running the setup again. |
| 0010 Consumer ack, retry, DLQ | Manual ack after the SQLite commit, prefetch 10, messages that can never be processed go straight to the DLQ, in-process retry with exponential backoff (3 attempts) then DLQ, never `requeue:true` in a loop; automatic connection/topology recovery. | Repeated crashes with prefetch > 1 can push innocent messages into the DLQ (no loss, manual republish); use `Consumer:PrefetchCount=1` for risky handlers. |
| 0011 Publisher confirms and channels | One publishing channel protected by a lock, confirm awaited inside it, separate channel-wait timeout; deterministic `MessageId` (UUID v8, SHA-256 of event type + `OrderId`); retry with backoff, unroutable messages fail without retry. | Throughput is about one publish per round trip; an HTTP retry is deduplicated only if the client sends the same `orderId`. |
| 0012 SQLite idempotency | One SQLite database per consumer (WAL, `synchronous=FULL`): side effect and `MessageId` written in the same transaction, ack only after commit. | Covers only effects written in that database (external effects would need an outbox); the dedup table grows without limit; a second `OrderCancelled` for the same order is treated as a duplicate. |

---

## 12. Support essentials

Short version for support staff. Commands run in Windows PowerShell 5.1 **as administrator**. The full
procedures (DLQ recovery, installer errors, escalation) are in the
[support runbook](docs/support-runbook.md) (local-only, not in the repository).

### Is the system healthy?
```powershell
Get-Service OrderEvents.*, RabbitMQ | Format-Table Name, Status, StartType   # all must be Running
$oe = 'C:\Program Files\OrderEvents\Provisioning\OrderEvents.Provisioning.exe'
& $oe status
$LASTEXITCODE    # 0 = healthy, 7 = broker reachable but something is wrong
Invoke-RestMethod http://localhost:5080/health   # Publisher API: Healthy / Unhealthy
```
`status` only reads, it changes nothing: it checks broker, alarms, vhost, exchanges, queues, attached
consumers and the number of messages in the DLQs (`StatusCommand.cs`). It uses the `orderevents-admin`
credentials from the `.cred` file, so it must run from an administrator prompt.

Provisioning tool exit codes (same for every command, `ExitCodes.cs`): 0 ok · 1 unexpected error ·
2 invalid arguments · 3 invalid or busy port · 4 broker unreachable or not installed · 5 authentication
failed · 6 upgrade not supported · 7 broker API error / degraded state · 8 administrator rights needed
(or `%ProgramData%\OrderEvents` owned by an untrusted account).

A queue that grows is **not** data loss: the messages wait for the consumer to restart. A DLQ with
messages (> 0) needs analysis.

### Where the logs are
| What | Where |
|---|---|
| OrderEvents services | `%ProgramData%\OrderEvents\logs\<ServiceName>\<ServiceName>-YYYYMMDD.clef`, one JSON line per event (CLEF), kept 30 days |
| Provisioning tool | `%ProgramData%\OrderEvents\logs\OrderEvents.Provisioning\provisioning-<date>.json` |
| Warnings and errors | Event Viewer → Windows Logs → Application, Source = service name (e.g. `OrderEvents.Billing`) |
| RabbitMQ | ask the broker: `rabbitmq-diagnostics -q log_location` (from RabbitMQ's `sbin` folder) |
| Setup / MSI | see [chapter 5](#installation-logs-and-exit-codes) |

```powershell
$dir  = "$env:ProgramData\OrderEvents\logs\OrderEvents.Billing"
$file = Get-ChildItem $dir -Filter *.clef | Sort-Object LastWriteTime -Descending | Select-Object -First 1
Get-Content $file.FullName | ConvertFrom-Json |
  Where-Object { $_.'@l' -in 'Warning', 'Error', 'Fatal' } |
  Select-Object '@t', '@l', '@mt', '@x' | Format-List
```
In CLEF, a missing `@l` field means level Information.

### Things NOT to do
- Do not delete RabbitMQ's data folder (`%RABBITMQ_BASE%\db`): it contains all messages not yet consumed.
- Do not delete `%ProgramData%\OrderEvents\data\`: it holds the deduplication; without it, redelivered
  messages would be processed again (duplicate invoices).
- Do not *Purge* queues and never use `provision --remove-unselected --force`; on a DLQ, export the
  messages first and get approval.
- Do not upgrade Erlang or RabbitMQ by hand outside the setup (RabbitMQ does not support downgrades [F12]).
- Do not use the `guest` user; for the dashboard use a personal `support-user`.
- Do not edit `installer.ini` (it is rewritten): use `config\override.json`, then restart the service.
- Do not edit or copy the `.cred` files; if they are damaged, regenerate them with `provision`
  ([chapter 6](#broker-credentials)), listing only the installed consumers.
- Do not leave the demo switches (`Billing:SimulateCrashOnOrderAmount`,
  `Shipping:SimulateTransientFailures`) in `override.json`.

Restarting a consumer is safe: unacknowledged messages go back to the queue and deduplication by
`MessageId` prevents double processing.

---

## 13. Known limits and next steps

| Limit | Consequence | Next step |
|---|---|---|
| **No transactional outbox** (A4) | The Publisher API has no database of its own: if the calling system saves the order and then crashes before calling the API, or if it gets `503` and does not retry, the event does not exist. | *Transactional outbox* in the system that owns the order: save the event in a table in the same transaction as the business data and publish it in the background, marking as sent only the messages that were confirmed (`202`). |
| **Retry dedup depends on the client** | Deduplication of a repeated request works only if the client sends **the same `orderId`** again; without `orderId` every request creates a new order. | Make `orderId` mandatory or accept an idempotency key. |
| **Single node, no cluster** (A2) | If the broker's disk or machine fails, messages not yet consumed are lost; with the broker down the publisher answers `503`. | 3-node RabbitMQ cluster: quorum queues are already the right type for replication [F3]. |
| **No TLS** | AMQP and credentials in clear text on the network (today everything is on localhost). | TLS on AMQP and management before opening the broker to other machines. |
| **Publisher API without authentication or TLS** | Anyone who can reach the HTTP port can create or cancel orders. With `OPENFIREWALL=1` the rule is limited to the local subnet, but there is still no authentication. | Never expose it beyond a trusted subnet; before production: HTTPS and authentication (e.g. tokens or mTLS). |
| **Demo bootstrap password** | Visible with `docker inspect` on the `orderevents-demo` container. | Demo only: never use `Start-DemoBroker.ps1` for a real broker. |
| **Management on localhost only** | The dashboard can be used only from the broker machine (`broker-configure --management-ip 127.0.0.1`). | To expose it: TLS, a firewall rule limited to support IPs, personal `monitoring` users (`support-user`). |
| **DPAPI LocalMachine** | Any process on the machine can decrypt the blob; the real protection is the file ACL (`CredentialStore.cs`, ADR 0004). | A vault (Windows Credential Manager, Azure Key Vault, HashiCorp Vault…) and password rotation. |
| **No monitoring/alerts** | A growing queue or a non-empty DLQ goes unnoticed. | Alerts on queue length, DLQ messages, attached consumers (Prometheus plugin or HTTP API; today there is `OrderEvents.Provisioning.exe status`). |
| **Consumers enabled later** | They do not receive past events. | A RabbitMQ *stream* in parallel to replay history. |
| **RabbitMQ.Client 7.3.0 connection close** | `CloseAsync` sometimes hangs. Mitigation: close with a 5 s timeout, then abort; no loss because the broker requeues unacknowledged messages (ADR 0011). | Check again at every library update. |
| **RABBITMQ_BASE** | RabbitMQ configuration and data live in the `%APPDATA%` of the administrator who installed the broker (ADR 0007); provisioning looks for it in this order: `--rabbitmq-base` option → machine variable `RABBITMQ_BASE` → the service's erlsrv registration (registry keys **NOT VERIFIED**) → `%APPDATA%\RabbitMQ` of the current user. | Set a machine-level `RABBITMQ_BASE` (e.g. `%ProgramData%\RabbitMQ`) before installing RabbitMQ (proposed in ADR 0007). |
| **WiX v5** | A line no longer actively maintained; MS-RL licence to be assessed [F22], ADR 0001. | Decide on OSMF + current version before production. |
| **Installer never run** | Setup built but no scenario tested (no admin, no Windows Sandbox/VM). | Run `docs/installer-test-matrix.md` (local-only, not in the repository) on a clean VM. |
| **Ordering not guaranteed** | Handlers must tolerate out-of-order events (today: the cancellation is parked). | Versioned state per order, or *single active consumer* if strict ordering is needed. |

---

## Sources
Web sources accessed **2026-11-26**. The sources used in the code and in the ADRs are listed in the ADRs.

| ID | Source |
|---|---|
| F1 | RabbitMQ, tutorial "Publish/Subscribe" (.NET): <https://www.rabbitmq.com/tutorials/tutorial-three-dotnet> |
| F2 | RabbitMQ, "Consumer Acknowledgements and Publisher Confirms": <https://www.rabbitmq.com/docs/confirms> |
| F3 | RabbitMQ, "Quorum Queues": <https://www.rabbitmq.com/docs/quorum-queues> |
| F4 | RabbitMQ, "Dead Letter Exchanges": <https://www.rabbitmq.com/docs/dlx> |
| F5 | RabbitMQ, "Consumer Prefetch": <https://www.rabbitmq.com/docs/consumer-prefetch> |
| F6 | RabbitMQ, "Broker Semantics" (Message ordering guarantees): <https://www.rabbitmq.com/docs/semantics> |
| F7 | RabbitMQ, "Authentication, Authorisation, Access Control": <https://www.rabbitmq.com/docs/access-control> |
| F8 | RabbitMQ, "Publishers" (Unroutable Message Handling): <https://www.rabbitmq.com/docs/publishers> (accessed 2026-11-27) |
| F9 | RabbitMQ, "Installing on Windows": <https://www.rabbitmq.com/docs/install-windows> |
| F12 | RabbitMQ, "Upgrading RabbitMQ": <https://www.rabbitmq.com/docs/upgrade> |
| F16 | Microsoft Learn, "Concurrent Installations": <https://learn.microsoft.com/en-us/windows/win32/msi/concurrent-installations> |
| F17 | Microsoft Learn, "MsiExec.exe and InstMsi.exe error messages": <https://learn.microsoft.com/en-us/windows/win32/msi/error-codes> |
| F18 | Microsoft Learn, "msiexec": <https://learn.microsoft.com/en-us/windows-server/administration/windows-commands/msiexec> |
| F23 | Microsoft Learn, "Windows Installer Features": <https://learn.microsoft.com/en-us/windows/win32/msi/windows-installer-features> (accessed 2026-11-27) |
| F21 | WiX Toolset, "Burn bundles": <https://docs.firegiant.com/wix/tools/burn/> |
| F22 | WiX Toolset, "Open Source Maintenance Fee": <https://docs.firegiant.com/wix/osmf/> |

The Erlang/RabbitMQ compatibility and the GitHub releases in `Versions.props` were verified on
2026-11-26 (links in the `Versions.props` comment).
