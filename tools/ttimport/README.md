# ttimport

`ttimport` builds a non-archival [time travel](../../ledger/timetravel/README.md) node (`EnableTimeTravel: true`, `Archival: false`) from either an archival node's block database or a read-only block archive instead of the network. It writes the account DB and the history of every round into a new data directory, then copies over the last blocks algod needs. algod started on that directory continues from the network.

A time travel node must be built from genesis, since the history comes from every round's state delta and fast catchup is refused. Syncing from genesis over the network takes weeks on mainnet. On fnet's first 40k rounds, `ttimport` replayed ~8,700 rounds/s, ~35× a network sync and 1.6× applying the blocks one by one with `AddBlock`, and produced a byte-identical history.

## How it works

- With `-blocks`, the ledger opens the source SQLite database in place. With `-archive`, it reads old rounds through the ledger's block-archive reader and the archive's `BlockArchiveDir` setting; it does not copy the full archive into SQLite.
- Replay follows algod's restart path and does not check certificates or signatures, so use a verified archive. The replay starts from wherever the data directory's account DB stands and ends at the last complete archived segment available when the import begins.
- `ttimport` never writes to either source. In archive mode it first copies the archive's latest segment to the output block database so the ledger can discover the tip. After replay, the output gets, in one transaction, the blocks that catchpoint catchup would fetch: about 1,000 rounds before the account DB's round, more while state proofs lag, up to the replayed tip.
- Both `Archival` and catchpoint tracking are off for the run, so the ledger neither resets nor prunes the archive. Replay adds no blocks to the source.

## What you need

- **One source for the same network:** either an archival node's block database holding every round from genesis, or a block archive holding complete segments from genesis. The block archive must be available read-only to `ttimport` and must be separate from the output data directories.
  - The archival node can keep running. Blocks it writes during the import are left for a rerun, which replays only the new rounds. This was tested with a writer appending blocks to the archive the way algod's block queue does.
- **Disk for the new data directory:**
  - the history: ~65 GB on mainnet (57–73, see the [estimate](../../ledger/timetravel/README.md#mainnet-estimates)), 3.2 GB for fnet's 25.3 M rounds;
  - the account DB of a non-archival node;
  - about 1,000 blocks.
  
  The history is read at random by queries at past rounds, so put it on a fast disk (`TimeTravelDBDir`).
- **Binaries from this fork:** `ttimport`, and the `algod` and `goal` that run the node afterwards. `make build` installs all three in `$GOPATH/bin`. Once `crypto/libs` is built, `go build -o . ./tools/ttimport ./cmd/algod ./cmd/goal` builds them into the current directory.

## Building a node

1. Create the data directory with the network's `genesis.json` and a `config.json`:

   ```sh
   mkdir ~/tt
   cp <archival data dir>/genesis.json ~/tt/
   cat > ~/tt/config.json <<'EOF'
   {
     "EnableTimeTravel": true,
     "Archival": false
   }
   EOF
   ```

   Set anything that decides where the ledger's files go **now**: `TimeTravelDBDir`, `HotDataDir`, `ColdDataDir`, `TrackerDBDir`, `BlockDBDir`. `ttimport` writes to the directories they resolve to, and algod later looks for its files there. None of them may resolve to the archive's directory. `TimeTravelCheckpointInterval` is also fixed once the history exists; keep the default of 1.

   Two more settings are fixed from the first round and belong in this file for a node that serves search: `TimeTravelRangeRounds` splits the history into sealed, movable ranges of that many rounds (`ledger.timetravel.ranges/`, managed with [`ttrange`](../ttrange)), and `EnableTimeTravelIndex` writes the lookup index (transactions by ID, address, asset and app; asset holders; app opt-ins; auth addresses; asset names; proposers) in the same batch as each round's state. A history imported without them has to be imported again to get them.

2. Run the import:

   ```sh
   ttimport -archive /var/lib/algorand/block-archive/testnet-v1.0 -d ~/tt
   ```

   On a 40k-round fnet archive:

   ```
   replaying rounds 1..40000 of the source; start algod on /home/me/tt only after this finishes
   replayed to round 40000 in 3s (13663 rounds/s)
   /home/me/tt/fnet-v1/ledger.block.sqlite now holds rounds 38995..40000
   ```

   For a SQLite source, use `-blocks /path/to/ledger.block.sqlite` instead. A replay that can take days prints a progress line every 10 seconds:
   - the replayed round and its block's date;
   - rounds/s and txns/s over the interval, and overall rounds/s;
   - the share of the interval spent reading blocks, writing the account DB, and writing the history;
   - resident memory, split into the Go runtime's (with the heap's live bytes) and the rest, which is mostly the history's block cache and memtables and SQLite's page caches.

   Blocks are read on a goroutine a few blocks ahead, so a block-read share near 100% means the replay is waiting on the archive's disk. On an HDD archive this gets much worse once memory runs short. Early mainnet rounds replayed at ~5–7k rounds/s on HDDs.

3. If the import is interrupted, rerun the same command. Ctrl-C kills the run (it cannot stop cleanly), and a rerun resumes from the account DB's last commit. A replay commits at least every 10,000 rounds, so at most that many are replayed again. Until a run completes, the data directory's block database is behind its account DB, and algod refuses to start:

   ```
   couldn't initialize the node: the account DB is at round 19998 but the block DB ends at round 0: rerun tools/ttimport if it was interrupted, or delete the account DB to resync from genesis
   ```

4. Start the node. If the archival node kept running, a last rerun just before starting brings the directory up to the archive's current tip, so algod has fewer rounds to fetch. A rerun on a complete directory replays only the rounds after the account DB's round, and leaves the block database alone when it already reaches the archive's tip.

   ```sh
   goal node start -d ~/tt
   goal node status -d ~/tt
   curl -H "X-Algo-API-Token: $(cat ~/tt/algod.token)" "$(cat ~/tt/algod.net)/v2/ledger/supply?round=1000"
   ```

   algod catches up the rounds after the archive's last one from the network, verifying certificates as usual. The node no longer needs the archive.

## Removing no-op records

Stores written before the ledger skipped [no-op writes](../../ledger/timetravel/README.md#no-op-writes) hold a record for the totals and the rewards pool in nearly every round. With the node stopped, remove them:

```sh
goal node stop -d ~/tt
ttimport -dedup -d ~/tt
goal node start -d ~/tt
```

On fnet's 25.3 M rounds:

```
removing no-op records from /home/me/tt/fnet-v1/ledger.timetravel (rounds 0..25314401, 3.21 GiB)
scanned 91824136 records, removed 50291820
removed 50291820 records in 22s; compacting
compacted in 59s: 3.21 GiB -> 2.94 GiB
```

Reads and `/versions` answer the same afterwards. The one difference: objects created and deleted within a single round (apps, assets, holdings, local states) no longer count toward `MaxAPIResourcesPerAccount` in `/v2/accounts/{address}/versions`. Ctrl-C is safe, and a rerun finishes the job. While algod runs on the directory, the store is locked and `-dedup` refuses it.

## Flags

| flag | |
|---|---|
| `-blocks` | source SQLite block database; the file must be named `ledger.block.sqlite` |
| `-archive` | source block archive directory; mutually exclusive with `-blocks` |
| `-d` | the data directory to build: `genesis.json`, and `config.json` with `EnableTimeTravel` and without `Archival` |
| `-dedup` | instead of importing, remove the no-op records from the time travel store of `-d` (no `-blocks`); single stores only, ranges are written without them |
| `-until <round>` | with `-archive`: stop the replay at this round instead of the archive's last one, for timing samples; a later run without it continues from there |
| `-v` | also print the ledger's info log |
| `-cpuprofile <file>` | CPU profile of the run, kept on Ctrl-C |
| `-memprofile <file>` | heap profile, rewritten whenever resident memory reaches a new high (from 1 GiB, in 256 MiB steps) and on Ctrl-C, so that one survives an OOM kill |

## Refusals

`ttimport` refuses, before replaying:

- a `config.json` without `EnableTimeTravel`, or with `Archival`;
- a source not named `ledger.block.sqlite`, a missing source, and a source with no blocks or complete archive segments;
- a source from another network, judged by its network ID and genesis hash against `genesis.json`;
- a data directory whose ledger directories resolve into the source's directory.

The ledger refuses a data directory that is ahead of the source. For an archival time travel node (`Archival: true`), sync from genesis over the network instead.
