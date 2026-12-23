# ttrange

`ttrange` lists, verifies and moves the sealed ranges of a [time travel](../../ledger/timetravel/README.md) history that `TimeTravelRangeRounds` split into ranges. The node or `algotimetravel` using the history must be stopped: the current range is locked while it runs, and `ttrange` refuses to open it.

```sh
ttrange -d <data dir> list
ttrange -d <data dir> verify [first round...]
ttrange -d <data dir> move <first round> <destination dir> [-remove-old]
```

- `list` prints the rounds per range, the last stored round, and for every sealed range its rounds, the number of objects it has records of, its checksum and its location.
- `verify` recomputes each range's checksum where it is now and compares it with the catalog. Without rounds it checks every sealed range. It exits non-zero if any differs.
- `move` copies one range to the destination directory, checks the copy's checksum against the catalog, opens it, and only then records the new location in the catalog. The copy at the old location stays unless `-remove-old` is given, so a move to the NAS can be checked from the node before the local copy goes. An interrupted move leaves a partial copy that the next move of the same range removes first; the catalog never points at an unchecked copy.

The destination may be on other storage, such as a read-only NFS mount of the NAS, as long as the node can read it at its catalogued path. A sealed range is opened read-only and without a lock file, so a range on the NAS can be read by several nodes. The key filters stay in the ranges directory on the node, so a read skips the ranges that never wrote the object without touching them.

To move a range back, `move` it to a directory under the ranges directory again. The ranges directory, `catalog.json` and `filters/` must stay where `TimeTravelDBDir` (or `BlockDBDir`) puts them.
