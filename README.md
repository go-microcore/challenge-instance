# Microcore Challenge Instance

[![Build](https://github.com/go-microcore/challenge-instance/actions/workflows/release.yaml/badge.svg)](https://github.com/go-microcore/challenge-instance/actions/workflows/release.yaml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Docker Pulls](https://img.shields.io/docker/pulls/microcorelab/challenge-instance.svg)](https://hub.docker.com/r/microcorelab/challenge-instance)

> **⚠️ Release Candidate — Not Production Ready**
>
> This project is currently in Release Candidate (RC) status and is not yet recommended for production use. The core architecture and public APIs are established, but the project is still undergoing production hardening, including further testing, operational validation, and refinement of edge cases. The current release is intended for evaluation, development, experimentation, and early adoption. Production readiness is planned for a future stable release.

Challenge instance is a verification engine built for secure, short-lived, action-bound confirmation flows. Instead of treating authentication as a single credential check, it creates challenge objects that are tied to a specific action, user, resource, or intent and only become valid after successful verification. This makes it useful for email confirmations, MFA events, secure account changes, and any workflow where the user must prove intent before the platform performs the action. In a distributed system, this is exactly the kind of service that prevents “unsafe direct action” patterns and makes security more deliberate and auditable. It is a control layer for trust, not just an OTP generator.

## Features

- Challenge creation
  - Create time-limited challenge records
  - Bind challenge state to action-specific metadata
  - Generate secure numeric codes for verification
- Challenge delivery
  - Send verification codes through email or Telegram
  - Template-driven or backend-driven dispatch according to channel
  - Support for both direct delivery and integrated messaging
- TTL and attempt enforcement
  - Expiration window per challenge
  - Attempt limits to prevent brute-force or abuse
  - Policy around challenge validity and retries
- Resend logic
  - Reissue or resend a challenge when the original has expired or failed
  - Protects user flows without weakening security
- Verification flow
  - Validate challenge value against stored secret state
  - Check payload, TTL, and usage rules
  - Return only a verified state for downstream systems
- Consume-after-confirmation model
  - Challenge can be consumed once the verification succeeds
  - Prevents replay and duplicate confirmation actions
- Idempotency and safety controls
  - Helps avoid repeated execution of sensitive actions
  - Makes challenge-based authorization a reliable security primitive
- Platform integration
  - Designed to be consumed by identity-service and other security-sensitive modules
  - Provides reusable challenge semantics across the platform

## Documentation
[https://microcore.dev/services/challenge/instance](https://microcore.dev/services/challenge/instance)

## License

This project is licensed under the terms of the [MIT License](LICENSE).

Copyright © 2026 Microcore
