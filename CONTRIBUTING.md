# Contributing to RayNeoHub

Thank you for helping build an open, safety-first Human-in-the-Loop hub for smart glasses!

## Development Setup

RayNeoHub's core has **zero third-party Python dependencies** (Python 3.11+ stdlib only):

```bash
git clone https://github.com/catdddmouse/rayneo-hub.git
cd rayneo-hub
python3 -m unittest discover -s tests -v
```

All unit tests run completely offline and are isolated from `~/.config/rayneo-hub/` via `tests/__init__.py` and `tests/fixtures_projects.json`.

## Coding & Safety Standards

1. **Preserve Core Safety Invariants**:
   - Never bypass `(decision_id, revision, expected_status)` optimistic locking.
   - Never execute outbound messages or agent dispatches directly from LLM/NLU output without explicit human confirmation.
   - Never leak raw private chat plaintext or credentials into lockscreen notifications or diagnostic logs (use `hub_logging.log_event`).
2. **Zero Personal Hardcodes**:
   - All user projects, paths, branch names, aliases, device models, and hotwords must come from `hub_config.py` (`~/.config/rayneo-hub/projects.json`) or `~/.config/rayneo-hub/env`.
   - Use generic fixture identifiers (`alpha-api`, `beta-client`, `PROJ01`, etc.) in tests and docs.
3. **Strict License Isolation**:
   - RayNeoHub is licensed under **Apache-2.0**.
   - Do **not** vendor or copy code from `AGPL`, `GPL`, `Commons Clause`, or proprietary/reverse-engineered repositories into this repo. Integrate external tools only across clean HTTP/CLI/adapter boundaries.
4. **Stdlib-First Core**:
   - Keep core modules (`hub_config.py`, `hub_store.py`, `hub_server.py`, `approval_hub.py`, `adapters.py`, `notifier.py`, `triage_engine.py`, `voice_resolver.py`) free of mandatory third-party `pip` dependencies.

## Pull Request Checklist

- [ ] `python3 -m unittest discover -s tests -v` passes locally (including under a clean temp `HOME`).
- [ ] New features or bug fixes include targeted regression tests in `tests/`.
- [ ] No secrets, tokens, personal IPs, device UDIDs, or real chat transcripts in code, fixtures, or commit messages.
- [ ] Updated `README.md` / `ADAPTERS.md` / `ROADMAP.md` if adding an adapter or config option.

## Security & Privacy Reporting

If you discover a security bug (e.g., token replay, optimistic-lock bypass, allowlist bypass, or plaintext leakage), please open a private security advisory or contact the maintainers before public disclosure.
