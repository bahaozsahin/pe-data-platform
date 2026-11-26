## What and why

<!-- One or two sentences. Link the issue if there is one. -->

## Architecture

<!-- Which section of docs/architecture.md this touches, or "none". -->

## Proof

<!-- pytest output; a Dagster run result if pipeline behaviour changed. -->

## Checklist

- [ ] One task, under ~400 changed lines, rebased on `main`
- [ ] Exact versions pinned for any new package or image
- [ ] Reruns stay idempotent (data first, state last)
- [ ] No secrets or `.env` values in code, logs or output
- [ ] `docs/architecture.md` and `README.md` updated if behaviour or a decision changed
