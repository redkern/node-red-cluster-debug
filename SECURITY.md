# Security policy

Do not expose Node-RED admin endpoints or Redis to untrusted networks. Configure `adminAuth`, grant
`redkern.cdbg.read` only to authorized users, and protect the Redis URL and optional encryption key as secrets.

Debug payloads can contain sensitive data. This plugin removes credential-like fields but does not detect or mask
personal data. Report security issues privately to the repository maintainers.
