# Altocumulus

> A peer-to-peer, erasure-coded storage system built on top of IPFS

Altocumulus stores files across a swarm of IPFS nodes and keeps them safe when
peers fail. You choose how each file is protected:

- **Replication**: either complete copies of the file on several peers, or
  copies of the file split into shards (sharding).
- **Erasure coding (EC)**: Reed-Solomon coding with parameters (N, K). The file
  is split into N data shards and K parity shards spread over different peers.
  It survives the loss of up to K of those peers while using much less space
  than full copies. Altocumulus uses the striped layout.

When a peer disappears, Altocumulus **repairs** the lost data automatically on
the remaining peers.

Altocumulus is a fork of [IPFS Cluster](https://ipfscluster.io). It keeps the
same three programs and their names:

| Program                | Role                                                    |
| ---------------------- | ------------------------------------------------------- |
| `ipfs-cluster-service` | The peer. Runs next to one IPFS (kubo) daemon.          |
| `ipfs-cluster-ctl`     | The command line client. Used to add and retrieve files. |
| `ipfs-cluster-follow`  | Optional follower peer.                                 |

---

## Table of Contents

- [Install](#install)
- [Start a cluster](#start-a-cluster)
- [Add a file](#add-a-file)
- [Retrieve a file](#retrieve-a-file)
- [Repair](#repair)
- [Paper](#paper)
- [License](#license)

---

## Install

You need Go 1.24 or newer and a running [kubo](https://github.com/ipfs/kubo) (IPFS) daemon on every peer.

```sh
git clone <your-altocumulus-repo-url>
cd Altocumulus
make install        # or: go build ./cmd/ipfs-cluster-service ./cmd/ipfs-cluster-ctl
```

## Start a cluster

On every machine, start kubo, then initialise and start the peer:

```sh
ipfs daemon &
ipfs-cluster-service init
ipfs-cluster-service daemon
```

To join an existing cluster, give the new peer the address of a running one:

```sh
ipfs-cluster-service daemon --bootstrap <multiaddress-of-an-existing-peer>
```

Check that the peers see each other:

```sh
ipfs-cluster-ctl peers ls
```

For a quick local test with 3 peers, use `docker-compose up`.

## Add a file

All files are added with `ipfs-cluster-ctl add`. Always give the file a
**unique `--name`**: Altocumulus uses the name to find the file's pieces again
when you retrieve it.

### Replication: complete copies

The whole file is stored on several peers. `--rmin` and `--rmax` set how many
copies.

```sh
ipfs-cluster-ctl add --name myfile --rmin 3 --rmax 3 ./myfile.bin
```

### Replication: sharding

Add `--shard` to split the file into shards. Each shard is replicated on
several peers, so no single peer has to store the whole file.

```sh
ipfs-cluster-ctl add --name myfile --shard --shard-size 104857600 --rmin 3 --rmax 3 ./myfile.bin
```

### Erasure coding

Add `--shard` and `--s_ec` (striped layout), then set the Reed-Solomon
parameters with `--or` (N data shards) and `--par` (K parity shards).

```sh
# RS(4,2): 4 data shards + 2 parity shards, 1 MiB chunks
ipfs-cluster-ctl add --name myfile --shard --s_ec --or 4 --par 2 --chunker size-1048576 ./myfile.bin
```

| Flag                     | Meaning                                                       |
| ------------------------ | ------------------------------------------------------------- |
| `--shard`                | Split the file into shards (required for sharding and for EC)  |
| `--shard-size <bytes>`   | Maximum size of a shard                                       |
| `--rmin`, `--rmax`       | Number of copies (replication)                                |
| `--s_ec`                 | Erasure coding with the striped layout                        |
| `--or N`                 | Number of data shards (N)                                     |
| `--par K`                | Number of parity shards (K): the file survives losing K peers |
| `--chunker size-<bytes>` | Chunk size in bytes (default `size-262144`)                   |

With EC you need at least `N + K` peers in the cluster, so that every shard of
a stripe lives on a different peer.

`add` prints the CID of your file. Keep it: you need it to retrieve the file.

## Retrieve a file

### Replicated file (complete copies or sharding)

Replicated files are normal IPFS content, so they are retrieved through IPFS:

```sh
ipfs get <CID>
```

### Erasure-coded file

```sh
ipfs-cluster-ctl get <CID>
```

The file is rebuilt and written to the current directory, in a file named
after the CID. Altocumulus fetches the chunks of each stripe from the peers in
parallel and only waits for the first N chunks to arrive, so slow or failed
peers do not slow the download. If some of the data chunks are missing, they
are rebuilt from the parity chunks and verified.

Option:

| Flag                | Meaning                                                           |
| ------------------- | ----------------------------------------------------------------- |
| `--interval <secs>` | How often the fastest peers are re-discovered. Default `1.0`.     |

`get` prints some timings at the end (metadata time, download time,
reconstruction time). `ipfs-cluster-ctl get` only works for files added with
`--s_ec`.

## Repair

Peers send each other heartbeats. When a peer stops answering, the others
detect it and automatically rebuild the data it held on the remaining peers:
replicated data is copied again from surviving copies, and erasure-coded
shards are reconstructed from the surviving shards. For erasure-coded files,
Altocumulus uses **Apollo** (`Apollo.go`) to schedule the repair tasks.

To turn automatic repair off, set `disable_repinning` to `true` in the peer
configuration.

The repair algorithms and their evaluation are described in the Altocumulus
paper (see below).

## Paper

The design of Altocumulus, is explained in the
Altocumulus paper: <https://hal.science/hal-05577974>.

For everything inherited from IPFS Cluster (peers, pins, REST API,
configuration), see <https://ipfscluster.io/documentation/>.

## License

Dual-licensed under Apache 2.0 and MIT, like the IPFS Cluster project it is
based on. See `LICENSE-APACHE` and `LICENSE-MIT`.