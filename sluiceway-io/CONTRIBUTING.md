# Contributing to sluiceway-io

## Checkpoint format internals

The stored envelope and the forward-only migration rules are described in [README.md](README.md).
Checkpoints written before the envelope existed have no `version` and are read as an implied
version 0, whose layout differs per adapter. Each adapter therefore owns an enum of exactly the
layouts it has written: `ObjectStoreLayout` in `src/checkpoint/object_store.rs` (also used by
`FileCheckpoint`) and `SqlLayout` in `src/checkpoint/sql.rs`. The shared pieces (`Version<N>`,
the envelope structs, `Header`, and `encode`/`encode_string`) live in `src/checkpoint/format.rs`.

The layout enums have no serde derives on purpose. Each adapter's `decode` reads the payload's
`Header` first and then deserializes exactly one variant, instead of trying variants in order the
way `#[serde(untagged)]` does.

## Adding a format version

The steps for a hypothetical v2 that changes the envelope (for example, by adding a field):

1. **Define the envelope.** In `format.rs`, add a `V2_VERSION` constant and a `V2Envelope` struct
   whose `version` field is `Version<V2_VERSION>`, with `#[serde(deny_unknown_fields)]` and the
   same `new` and `into_cursor` methods. Keep `V1Envelope`: v1 payloads still have to be read.
2. **Make it the write format.** Point `encode` and `encode_string` at `V2Envelope` and set
   `CHECKPOINT_FORMAT_VERSION` to `V2_VERSION`. `V1Envelope::new` is then used only by tests, so
   mark it `#[cfg(test)]` or clippy reports it as dead code.
3. **Add a variant to each adapter's enum.** `ObjectStoreLayout` and `SqlLayout` each get a
   `V2(V2Envelope<C>)` variant. The compiler makes you handle it in `into_cursor` and the test-only
   `encode`. If v2 changes how the cursor is represented, convert older layouts in `into_cursor`.
4. **Add a decode arm in each adapter.** Each `decode` needs a `V2_VERSION` arm. The compiler does
   not enforce this. A missing arm fails safe, with v2 payloads rejected as `UnsupportedVersion`
   rather than misread, but the adapter cannot load its own checkpoints. Tests catch it.
5. **Check the header rules.** The SQL adapter treats a payload as an envelope only if it has
   exactly the fields `version` and `cursor`, because a legacy bare cursor can be any JSON. If v2
   adds a field, v2 rows would be decoded as bare v0 cursors and fail confusingly. Teach `Header`
   the new field and make the SQL rule accept either version's exact field set. The object-store
   rule (any `version` field means an envelope) needs no change.
6. **Update the tests.** `PINNED` becomes the v2 bytes. Each adapter's round-trip test gains a v1
   case alongside v0, and each adapter gets a test that writes v1 bytes, loads them, saves, and
   checks that v2 is written (like the existing v0 roll-forward tests). `rejects_unknown_versions`
   moves from 2 to 3.
7. **Update the docs.** The root `README.md`, this crate's `README.md`, the `lib.rs` crate docs, and
   the `format.rs` module doc show `{"version": 1, ...}` as the stored format.

Steps 4 and 5 are the ones the compiler won't catch. Step 5 only applies if v2 changes the set of
fields.
