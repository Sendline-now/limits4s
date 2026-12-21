# Security policy

[Back to the README](README.md)

## Report a vulnerability

Please do not open a public issue for a vulnerability. Report it privately through
[GitHub Security Advisories](https://github.com/sendline-now/limits4s/security/advisories/new) or by email to
[shadowsmind.dev@gmail.com](mailto:shadowsmind.dev@gmail.com).
Include the affected version, the impact and a small reproduction with secrets and personal data removed.

Only the latest published release is supported. Fixes are not back-ported, so upgrade to the current release
to get them.

## Operating a limiter

- Limits allow requests during a store outage by default. Set `OnStoreFailure.Refuse` on sensitive paths.
- Use identities verified by your application. Follow the [proxy guidance](docs/http.md#client-addresses)
  before trusting forwarding headers.
- Keep caller data out of limit names. Decisions contain original keys, hidden only in their printed form,
  and store errors can contain sensitive details.
  Hashed store keys still allow guesses against predictable inputs.
- Restrict access to the store and its scripting commands. Choose a separate prefix for each environment.
  Never replay a timed-out write on the assumption that the server discarded it.
