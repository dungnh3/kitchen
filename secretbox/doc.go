// Package secretbox encrypts sensitive fields at rest ([Box], AES-256-GCM
// with key rotation and required AAD) and hashes issued high-entropy secrets
// ([Hasher], HMAC-SHA256 with a pepper). Hasher is not for passwords. See
// USAGE.md; the stored format is a contract (docs/migration/secretbox.md).
package secretbox
