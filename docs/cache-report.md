# Prompt Cache-Hit Report

Use `scripts/cache_report.py` from a Mimir source checkout to analyze prompt-cache hit rates from a deployment's retained `logs/turns.jsonl` without modifying the home directory (do not copy deployment logs into the repo checkout).

> **Source checkout required:** `scripts/cache_report.py` is a repository script and is not exposed as a `mimir` CLI subcommand in PyPI wheels.

```bash
uv run python scripts/cache_report.py /path/to/mimir-home --from-date 2026-05-23 --to-date 2026-05-29
```

- **Date window:** inclusive UTC calendar days. Without `--from-date` / `--to-date`, defaults to the last 7 UTC days.
- **Input handling:** streams `logs/turns.jsonl` read-only. Missing logs error out; malformed or undated lines are skipped and counted. Turn log retention (`MIMIR_MAX_TURNS`) can truncate older windows.

## Token accounting semantics

- **Default (`inclusive`):** `usage.input_tokens` is treated as the inclusive prompt total recorded by `mimir/turn_logger.py::derive_result_fields`, with `usage.cache_read_input_tokens` (`read`) and `usage.cache_creation_input_tokens` (`write`) as subsets. `uncached = input_tokens - read - write`, and shares divide by `input_tokens`. Turns where `read + write > input_tokens` are flagged and excluded rather than clamped.
- **Exclusive fallback (`--input-semantics exclusive`):** when no AI message carries LangChain `usage_metadata`, the logger copies `response_metadata["usage"]` verbatim, which may hold Anthropic-raw exclusive `input_tokens`. Pass `--input-semantics exclusive` only for windows known to use that convention (denominator becomes `input + read + write`). Do not mix both conventions in one report.

## Reading the output

- A zero `write` share does not prove no cache entries were created: OpenAI-style providers report cache reads without a separate cache-write counter.
- Turns missing any of the three non-negative integer counters still count toward turn totals, are excluded from token shares, and appear as unmeasured (`n/a` means zero measured input tokens).
- Rows group by UTC day, `trigger`, and inferred session kind (`poller:`, `scheduler:`, or channel ID). The displayed model name comes from `<home>/.env` `MIMIR_MODEL_SPEC` when present (process overrides or historical model changes are not recorded per turn).
