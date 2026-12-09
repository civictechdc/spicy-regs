## Summary

<!-- What does this PR do? Why? Link any related issues with "Closes #123". -->

## Test plan

<!-- How did you verify this works? Paste relevant commands and output. -->

<!-- Mark checks that do not apply as N/A with a reason. Record live integration
     checks held for maintainer approval as held, not passed. -->

- [ ] `uv run pytest`
- [ ] `uv run ruff check .` and `uv run ruff format --check .`
- [ ] `uv run ty check`
- [ ] For schema or data dictionary changes: `uv run spicy-regs-dict check` and `uv run spicy-regs-dict generate`; inspect and commit generated `docs/tables` changes
- [ ] Manually exercised the change (describe how)

## Checklist

- [ ] My change is scoped to one concern
- [ ] I added or updated tests for new behavior
- [ ] I updated docs (README / CONTRIBUTING / module READMEs) if relevant
- [ ] Required CI checks pass; note any pending, held, or failing checks above
