# Hazelcast Client Protocol 1.0 — Wire Format Reference

This document describes the Hazelcast Client Protocol version 1.0 as implemented by Hazelcast IMDG 3.x clients. The Hazelcast Upgrade Proxy implements a server-side codec for this protocol.

## Connection Handshake

Immediately after establishing a TCP connection, the client sends a 3-byte handshake:

```
Offset  Bytes  Value
0       1      0x43  ('C')
1       1      0x42  ('B')
2       1      0x32  ('2')
```

The server does not send a handshake response. After the handshake, all communication uses framed messages.

## Message Frame Format

Every message has a fixed 18-byte header followed by a variable-length payload. All multi-byte values are **little-endian**.

```
Offset  Size     Field            Description
──────  ───────  ───────────────  ────────────────────────────────────────────
0       int32    Frame Size       Total message size in bytes (min 18)
4       uint8    Version          Protocol version (always 1)
5       uint8    Flags            Bit flags (see below)
6       uint16   Message Type     (serviceId << 8) | methodId
8       int32    Correlation ID   Unique per-connection request/response matcher
12      int32    Partition ID     Target partition (-1 for non-partitioned)
16      uint16   Data Offset      Byte offset where payload begins (usually 18)
18      ...      Payload          Operation-specific parameters
```

### Flag Bits

| Bit  | Name     | Description |
|------|----------|-------------|
| 0x80 | BEGIN    | First frame of a message |
| 0x40 | END      | Last frame of a message |
| 0x01 | EVENT    | Server-to-client event (listener callback) |
| 0x02 | LISTENER | Listener registration response |

A complete, unfragmented message has flags `0xC0` (BEGIN | END).

### Message Type Encoding

The 16-bit message type encodes the service and method:

```
messageType = (serviceId << 8) | methodId
```

| Service ID | Service | Example Operations |
|-----------|---------|-------------------|
| 0x00 | Client | authentication, ping, getPartitions |
| 0x01 | Map | get, put, remove, set, delete, size, clear |
| 0x02 | MultiMap | put, get, remove, keySet |
| 0x03 | Queue | offer, poll, peek, size |
| 0x04 | Topic | publish, addMessageListener |
| 0x05 | List | add, get, remove, size |
| 0x06 | Set | add, contains, remove, size |
| 0x07 | Lock | lock, unlock, tryLock |
| 0x09 | AtomicLong | get, addAndGet, compareAndSet |
| 0x0E | ReplicatedMap | put, get, remove |
| 0x13 | Cache (JCache) | get, put, remove |

## Payload Parameter Types

Parameters are packed sequentially in the payload with no delimiters. The receiver knows the layout from the message type.

### String

```
int32   length      Number of UTF-8 bytes (0 for empty string)
byte[]  data        UTF-8 encoded string bytes
```

### Data (Serialized Object)

```
int32   length      Number of bytes (-1 for null)
byte[]  data        Raw serialized bytes (HeapData format)
```

The Data bytes internally contain:

```
Offset  Size    Field
0       int32   Partition Hash    (used for partition routing)
4       int32   Serializer Type ID
8       ...     Serialized payload
```

### Primitive Types

| Type | Size | Encoding |
|------|------|----------|
| int32 | 4 bytes | Little-endian signed integer |
| int64 (long) | 8 bytes | Little-endian signed long |
| boolean | 1 byte | 0 = false, non-zero = true |
| byte | 1 byte | Unsigned byte value |

### Collections

Lists and sets are encoded as:

```
int32       count       Number of elements
element[]   elements    Each element encoded per its type
```

Entry sets (key-value pairs):

```
int32           count       Number of entries
(key, value)[]  entries     Key and value encoded sequentially per entry
```

## Key Message Formats

### Authentication (0x0002)

**Request:**
```
String   groupName            Cluster group name
String   groupPassword        Cluster group password
(additional fields: isOwnerConnection, clientType, serializationVersion, clientHazelcastVersion)
```

**Response:**
```
byte     status               0=OK, 1=CREDENTIALS_FAILED, 2=SERIALIZATION_MISMATCH
String   address.host         Server address hostname
int32    address.port         Server address port
String   uuid                 Assigned client UUID
String   ownerUuid            Owner connection UUID
byte     serializationVersion Negotiated serialization version
String   serverVersion        Server Hazelcast version string
int32    partitionCount       Number of partitions in the cluster
```

### GetPartitions (0x0008)

**Request:** (empty payload)

**Response:**
```
int32    addressCount         Number of member addresses
For each address:
  String   host               Member hostname
  int32    port               Member port
  int32    partitionCount     Number of partitions owned
  int32[]  partitionIds       Partition IDs owned by this member
```

### Ping (0x000D)

**Request:** (empty payload)
**Response:** (empty payload — void)

### Map.put (0x0101)

**Request:**
```
String   name          Map name
Data     key           Serialized key
Data     value         Serialized value
long     threadId      Client thread ID (for lock ownership)
long     ttl           Time-to-live in milliseconds (0 = infinite)
```

**Response:**
```
Data     response      Previous value (null if key didn't exist)
```

### Map.get (0x0102)

**Request:**
```
String   name          Map name
Data     key           Serialized key
long     threadId      Client thread ID
```

**Response:**
```
Data     response      Value (null if key not found)
```

### Map.remove (0x0103)

**Request:**
```
String   name          Map name
Data     key           Serialized key
long     threadId      Client thread ID
```

**Response:**
```
Data     response      Removed value (null if key not found)
```

### Map.set (0x010F)

**Request:**
```
String   name          Map name
Data     key           Serialized key
Data     value         Serialized value
long     threadId      Client thread ID
long     ttl           Time-to-live in milliseconds
```

**Response:** (void — empty payload)

### Map.delete (0x0109)

**Request:**
```
String   name          Map name
Data     key           Serialized key
long     threadId      Client thread ID
```

**Response:** (void — empty payload)

### Map.containsKey (0x0106)

**Request:**
```
String   name          Map name
Data     key           Serialized key
long     threadId      Client thread ID
```

**Response:**
```
boolean  response      true if key exists
```

### Map.size (0x011D)

**Request:**
```
String   name          Map name
```

**Response:**
```
int32    response      Number of entries in the map
```

### Map.clear (0x0120)

**Request:**
```
String   name          Map name
```

**Response:** (void — empty payload)

### Map.putIfAbsent (0x010E)

**Request:**
```
String   name          Map name
Data     key           Serialized key
Data     value         Serialized value
long     threadId      Client thread ID
long     ttl           Time-to-live in milliseconds
```

**Response:**
```
Data     response      Existing value if key was present, null if put succeeded
```

### Map.replaceIfSame (0x0105)

**Request:**
```
String   name          Map name
Data     key           Serialized key
Data     testValue     Expected current value
Data     value         New value
long     threadId      Client thread ID
```

**Response:**
```
boolean  response      true if replacement succeeded
```

### Map.getAll (0x0126)

**Request:**
```
String   name          Map name
int32    keyCount      Number of keys
Data[]   keys          Serialized keys
```

**Response:**
```
int32    entryCount    Number of entries
(Data, Data)[] entries Key-value pairs
```

### Map.putAll (0x011F)

**Request:**
```
String   name          Map name
int32    entryCount    Number of entries
(Data, Data)[] entries Key-value pairs
```

**Response:** (void — empty payload)

## Protocol Version Comparison

| Aspect | Protocol 1.0 (3.x) | Protocol 2.0 (4.0+/5.x) |
|--------|-------------------|------------------------|
| Header | Fixed 18 bytes | Multi-frame, 6 bytes per frame |
| Byte order | Little-endian | Little-endian |
| Message type | uint16 | int32 |
| Correlation ID | int32 | int64 |
| Handshake | "CB2" (3 bytes) | "CP2" (3 bytes) |
| Auth | GroupConfig (name+password) | clusterName + credentials |
| Cluster view | Polling (GetPartitions) | Push (addClusterViewListener) |
| Serialization | Portable (embedded schema) | Compact (schema-on-demand) |

These protocols are **completely incompatible** — a 3.x client cannot communicate with a 5.x server and vice versa. The Hazelcast Upgrade Proxy bridges this gap.
