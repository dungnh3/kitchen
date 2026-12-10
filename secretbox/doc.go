// Package secretbox encrypts sensitive fields stored at rest (PII,
// third-party OAuth tokens) and hashes secrets a service issues (API keys,
// tokens) so they can be stored and looked up safely.
//
// # Encryption
//
// [Box] seals values with AES-256-GCM (stdlib, random 96-bit nonce). Every
// value names the key that sealed it, so a keyring can hold old keys that
// still open values while a new active key seals new ones:
//
//	box, err := secretbox.New(secretbox.Config{Keys: keys, ActiveKeyID: "2026-12"})
//	ct, err := box.Seal(ctx, []byte(email), secretbox.AAD("users", "email", userID))
//	pt, err := box.Open(ctx, ct, secretbox.AAD("users", "email", userID))
//
// Associated data (AAD) is required. It binds a value to where it is
// stored: a ciphertext copied to another row or column fails to open. Build
// it with [AAD].
//
// [Box.Open] fails closed. A wrong key, tampered bytes or a wrong AAD all
// return [ErrDecrypt] and no plaintext; an unknown key ID returns
// [ErrUnknownKey]; a value that is not a secretbox value returns
// [ErrMalformed].
//
// Seal and Open work on bytes (bytea / BLOB columns); [Box.SealString] and
// [Box.OpenString] use unpadded base64url for TEXT columns. The byte format
// is a contract: values sealed by any version of this package must keep
// opening (docs/migration/secretbox.md).
//
// # Secret hashing
//
// [Hasher] hashes high-entropy secrets (tokens and API keys with at least
// 128 random bits) with HMAC-SHA256 and a pepper key. The hash is
// deterministic, so a service stores it in an indexed column, looks a row
// up by the hash of the presented token, and confirms with
// [Hasher.Verify] (constant time). Hasher is not for passwords or PINs:
// those need a slow hash.
//
// # Keys
//
// A [Key] is a short ID and 32 random bytes. Its text form is
// "id:base64" ([ParseKey], [ParseKeys], [GenerateKey]); generate one with
// GenerateKey or "openssl rand -base64 32". Keys, Boxes and Hashers print
// as [REDACTED] through fmt, kitchen/log and text/JSON marshalling, so they
// never reach logs. Raw keys are never used directly: Box and Hasher derive
// their own subkeys with HKDF-SHA256.
//
// # Rotation
//
// Add the new key everywhere, make it active, then re-encrypt with
// [Box.NeedsRotation] and [Box.Rewrap] (and re-hash with
// [Hasher.NeedsRotation]). Remove an old key only when no stored value
// names it.
package secretbox
