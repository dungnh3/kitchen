# secretbox: package rules

`secretbox` encrypts fields at rest and hashes issued secrets. Its output
lives in databases for years, so the byte format is a contract. Read
`USAGE.md`, `docs/design/secretbox.md` and `docs/migration/secretbox.md` first.

- **The at-rest format never changes in place.** Format v1 (`0x01 | len |
  keyID | nonce | ct | tag`), the hash form `hs1$<id>$<mac>`, the AAD
  encoding and the HKDF info strings are all frozen. A new construction gets
  a new version byte or prefix, added next to the old one, and old values
  keep opening. Record it in `docs/migration/secretbox.md`.
- **Known-answer vectors are never edited.** If `TestKnownAnswer*` in
  `contract_test.go` fails, the change breaks stored data: revert it.
- **Fail closed.** `Open` returns plaintext only after GCM authentication
  succeeds, never partial output. Wrong key, tampered bytes and wrong AAD all
  return `ErrDecrypt` and must stay indistinguishable. AAD stays required,
  and `AAD()` returns nil when any part is empty so it is refused too.
  `Hasher.Verify` uses `hmac.Equal` and treats anything unparsable, and the
  empty secret, as a mismatch; `Candidates("")` is empty. Only canonical
  encodings are accepted (no padding, no line breaks).
- **Keys never leave the package in readable form.** `Key`, `Box` and
  `Hasher` redact through `Format` (every fmt verb), `String`, `GoString`,
  `LogValue` and `MarshalText`; `Key.GobEncode` refuses. Errors and logs
  carry key IDs, never key bytes or plaintext. `EncodeKey`/`GenerateKey` are the only exits, for provisioning
  tools. Keep `TestRedaction` covering every print path.
- **Validate keys at construction.** Exactly 32 bytes, not all zeros,
  unique IDs and secrets, active key present. Constructors return errors;
  they never panic. Never relax a check to make a test pass.
- **Stdlib crypto only.** `crypto/aes`, `cipher.NewGCMWithRandomNonce`,
  `crypto/hkdf`, `crypto/hmac`. No hand-rolled nonces or constructions, and
  no new crypto dependency without asking the owner. Only this package
  and `pagination` (its own frozen page-token format, owner decision
  2026-12-11) may import `crypto/aes` / `crypto/cipher` (D7 depguard).
- **Not for passwords.** `Hasher` is HMAC with a pepper: for verifying
  high-entropy tokens, and for blind indexes with their own pepper. A
  password hash is a separate concern: ask first.
- **Tests:** keep `TestRedaction`/`TestRedactionAllVerbs` and
  `TestGobDoesNotWriteSecret` passing. Run the fuzzers (`FuzzOpen`,
  `FuzzHasherVerify`, `FuzzSealOpen`) after changing
  parsing; commit any crasher under `testdata/fuzz` as a regression seed.
