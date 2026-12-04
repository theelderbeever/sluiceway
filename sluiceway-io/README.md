# sluiceway-io

Durable checkpoint adapters for Sluiceway pipelines: `FileCheckpoint` (default `filesystem`
feature), `ObjectStoreCheckpoint` (`object-store`), and `SqlCheckpoint` (`sql-postgres`,
`sql-mysql`, `sql-sqlite`).

## Checkpoint format

Every adapter stores the same versioned JSON envelope, `{"version": 1, "cursor": <checkpoint>}`.
Migration is forward only: an adapter reads every layout it has ever written and always writes the
latest, so older checkpoints are upgraded on the next save.

Checkpoints written before the envelope existed have no `version` and are read as an implied
version 0. Loading a checkpoint with an unknown `version` fails with `CheckpointFormatError`
instead of being misread.

Contributing a new format version? See [CONTRIBUTING.md](CONTRIBUTING.md).
