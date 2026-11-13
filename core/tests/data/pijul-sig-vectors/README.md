# Pijul signature vectors

Data, not code: made once with the `pijul` 1.0.0-beta.26 command-line tool
and OpenSSH's `ssh-keygen`, so `core/tests/signatures.rs` can check Runes'
own signing and verification against Pijul's format without linking any
Pijul crate other than `pijul-core`.

The key was a throwaway made for these files; its secret half was deleted
from the repo (rn-zoy review), so only `key.pub` is here. Tests that need a
secret key make their own: `sign_matches_pijul_format` compares Runes'
signature with Pijul's byte for byte apart from the key and signature
bytes, and `keys_and_signatures_match_ssh_keygen` checks key files and
signatures against `ssh-keygen` when it is installed.

| File | What it is |
| --- | --- |
| `key.pub` | public half of `ssh-keygen -t ed25519 -N "" -C vector` (the secret half is not kept) |
| `pijul-identity.toml` | the Pijul identity naming that key (`[public_key] key` is how Pijul encodes a key) |
| `KK235DCOG3KX6IU5C7ZZJBBCE5OZK6LVTYF5SFIUFADCTZ46QF6QC.change` | a change recorded and signed by `pijul record --identity vec` |
| `pijul-signature.pem` | the `signature` field of that change's unhashed JSON, byte for byte |
| `ssh-keygen-signature.pem` | `ssh-keygen -Y sign -n pijul -O hashalg=sha256` over the same message |

How they were made (2026-11-13, macOS, OpenSSH's `ssh-keygen` and
`ssh-agent`; the agent was private to this run, `HOME` and
`PIJUL_CONFIG_DIR` pointed at an empty scratch directory):

```sh
ssh-keygen -q -t ed25519 -N "" -C vector -f key
ssh-agent -a a.sock; SSH_AUTH_SOCK=a.sock ssh-add key
# identities/vec/identity.toml as in pijul-identity.toml
mkdir r1 && cd r1 && pijul init
echo "hello vector" > a.txt && pijul add a.txt
SSH_AUTH_SOCK=../a.sock pijul record -a -m "vector change" --identity vec \
  --timestamp 2026-01-01T00:00:00Z
# message = Hash::to_bytes() of the change: 0x01 then the 32 BLAKE3 bytes
ssh-keygen -Y sign -n pijul -f key -O hashalg=sha256 msg.bin
```

Facts these files show (checked by the tests):

- Pijul writes a signing person's author entry as `{key = <base64 of the
  SSH wire public key>}`, the same text as `key.pub`'s second field.
- The signature is an armored SSHSIG, namespace `pijul`, hash `sha256`,
  over `Hash::to_bytes()` of the change hash, wrapped at 76 columns.
- `ssh-keygen -Y check-novalidate -n pijul` accepts Pijul's signature, and
  `ssh-keygen-signature.pem` carries the same blob wrapped at 70 columns
  (ed25519 is deterministic).
