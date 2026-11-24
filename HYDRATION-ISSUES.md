# Hydration: why job descriptions are missing or truncated

Handoff note for whoever is working on Stage's description capture.

## Status after the 2026-11-18 rebuild

Verified against the live database (`stage 1.2.1`, binary rebuilt 20:35):

| Issue | Status |
|---|---|
| **P0 — Lever drops `lists`** | **FIXED.** Belvedere posting now stores 4,953 chars (was 3,022) and contains `What You'll Do`, `What You'll Need`, `Master`, `PhD`. 1,067 of 1,181 Lever rows now carry a requirements-style section. |
| **P1 — Workday hydration** | **NOT FIXED.** 1,280 canonical rows, 1 with a description (0.1%). |
| **P1 — SmartRecruiters / Jobvite** | Partly. SmartRecruiters 54/459 (11.8%), Jobvite 34/71 (47.9%). |
| **P1 — Oracle Cloud** | Not fixed. 3/142 (2.1%), still paragraph-length. |
| **P2 — Greenhouse silent fallback** | Unchanged (no counter added). |
| **P3 — Aggregator feeds** | Unchanged, by design: simplify, speedyapply, vanshb03, zshah101, zapply all 0%. |

Database-wide coverage went **20.5% → 65.4%** (1,572/7,680 → 14,281/21,835),
but that is almost entirely the Lever fix plus a much larger Greenhouse/Ashby
sync. It does not change the picture for a US new-grad data/quant search: of 472
postings matching those preferences, 61 (12.9%) have text, because 411 of the
matches come from the description-less aggregator feeds.

## Why this matters

Stage is the discovery source for a resume-tailoring pipeline that reads
`stage list --mine --untracked --json` and needs the **full posting text** to
tailor against. Two consequences of the current state:

1. A posting with no description cannot be tailored at all, so it is skipped and
   never applied to.
2. A posting with a *truncated* description causes a **wrong decision**, not just
   a skipped one. This already happened: a Lever posting lost its entire
   `What You'll Need` section, which contained the required Master's/PhD and 2+
   years of experience. The pipeline concluded "no such requirement visible" and
   nearly queued a tailoring pass for a role the candidate is not eligible for.
   It only caught the problem by opening the live page separately.

Truncation is therefore strictly worse than absence.

## Current coverage (canonical rows, `jobs` where `duplicate_of is null`)

7,680 canonical postings, **1,572 with a description (20.5%)**, 6,108 without.

| Source | Rows | With desc | % |
|---|---:|---:|---:|
| greenhouse | 608 | 608 | 100% |
| ashby | 257 | 257 | 100% |
| lever | 167 | 160 | 96% |
| custom_json | 827 | 487 | 59% |
| oracle_cloud | 129 | 43 | 33% |
| simplify-new-grad | 1,411 | 0 | 0% |
| simplify | 1,059 | 0 | 0% |
| speedyapply-new-grad | 834 | 0 | 0% |
| **workday** | **685** | **0** | 0% |
| vanshb03 | 554 | 0 | 0% |
| vanshb03-new-grad | 464 | 0 | 0% |
| zshah101 | 267 | 0 | 0% |
| **smartrecruiters** | **89** | **0** | 0% |
| negar / espresso-jobs / northwestern-quant / zapply | 115 | 0 | 0% |

The last rows are the surprising ones: Stage has adapters for Workday and
SmartRecruiters, yet produces no descriptions from either.

## P0 — Lever silently drops the `lists` array

**This is the truncation bug, and it is the highest severity.**

`src/stage/sources/lever.py`:

- The `LeverPosting` model (lines ~30-42) declares `descriptionPlain` and
  `additionalPlain` but **has no `lists` field**.
- `to_job` (lines 60-68) joins only those two:
  ```python
  parts = (row.descriptionPlain, row.additionalPlain)
  description="\n\n".join(part for part in parts if part)
  ```

Lever's API returns posting bodies in three parts, and the third is dropped.
Verified against a live posting
(`api.lever.co/v0/postings/belvederetrading/337314ee-4de5-4b96-a419-1b9287a7df68?mode=json`):

| Field | Size | Content |
|---|---|---|
| `descriptionPlain` | 1,084 chars | company intro |
| `additionalPlain` | 1,938 chars | benefits, EEO, work schedule |
| `lists[0]` | 971 chars | **"What You'll Do"** |
| `lists[1]` | 988 chars | **"What You'll Need"** |

Stage stored 3,022 of 4,981 characters. The two `lists` entries, which hold the
duties and the requirements, were discarded. Every Lever posting is affected,
not just this one: `lists` is where Lever puts structured sections.

**Fix:** add `lists: list[LeverList] = []` to `LeverPosting` where
`LeverList` is `{text: str, content: str}`, and render each as
`### {text}\n{strip_html(content)}` after the two plain parts, in order.

**Acceptance:** for the posting above, the stored `description` contains both
`What You'll Do` and `What You'll Need`, and is >= 4,500 characters.

## P1 — Workday fetches no descriptions at all (685 rows, 0%)

`src/stage/sources/workday.py:553`:

```python
wanted = set(details)
fetched: list[DetailFetch] = []
if wanted:
    paired, fetched = await _attach_descriptions(company, client, paired, wanted)
```

`_attach_descriptions` (line 801) works: it GETs
`/wday/cxs/{tenant}/{site}{externalPath}` and reads `jobPostingInfo`. But it only
runs for ids already in `details`, and in practice that set is empty, so 685
canonical Workday postings carry no description.

**Fix:** decide the intended policy and make it explicit. Either
(a) populate `details` with every posting id on a first/seeding crawl, or
(b) give Workday a `detail_budget` (the Lever/other adapters have this as a
class attribute) so a bounded number of postings get hydrated per sync and the
rest are queued for later syncs.

**Acceptance:** after a sync, at least some Workday rows have
`length(description) > 300`, and the per-source coverage metric below reflects it.

## P1 — Adapters that exist but never hydrate

`smartrecruiters` (89 rows), `jobvite`, `bamboohr`, `breezy` all produce 0%
descriptions despite having adapters in `src/stage/sources/`. Either their list
endpoints are being used without a detail fetch, or the description field is not
being read. Worth one pass per adapter.

`oracle_cloud` averages **244 characters** across its 43 described rows, which is
a paragraph or less for a posting that is normally thousands of characters —
likely only a summary field is being captured.

## P2 — Greenhouse has a silent no-description fallback

`src/stage/sources/greenhouse.py:17,66-84`: on `ResponseTooLargeError` Stage
re-fetches with `content=false` and continues, emitting `TOO_LARGE` as a
degraded note. That is a reasonable trade, but it should be visible: if a large
board flips to description-less, nothing distinguishes it from a source that
never had descriptions. Consider surfacing the count of postings stored in this
mode per board.

## P3 — The aggregator feeds are title-only by design

`simplify.py:105` (`description=strip_html("")`), `speedyapply.py:141`
(`description=""`), and `community_feeds.py:97` (`description=""`) hardcode an
empty description. Rate limiting is *not* the cause: the split is 0% or 100% per
source with nothing in between, which a rate limit could not produce.

These feeds are still valuable as **discovery**, because they surface postings
whose employers Stage does not crawl directly. The hydration opportunity is to
follow the link they give:

Of 426 queue-eligible postings with no description, **188 point at an ATS host
Stage can already parse**:

| Apply host | Count | Adapter exists |
|---|---:|---|
| `job-boards.greenhouse.io` / `boards.greenhouse.io` | 37 | yes |
| `jobs.lever.co` | 17 | yes (after the P0 fix) |
| `jobs.ashbyhq.com` | 12 | yes |
| `*.myworkdayjobs.com` | 10 | yes (after the P1 fix) |
| `apply.workable.com` | 13 | yes |
| rippling / jobvite / smartrecruiters / westmonroe / omegahires | ~40 | partly |
| `go.vansh.nyc` (GitHub-pages aggregator) | 47 | no |
| amazon.jobs, lifeattiktok.com | 19 | no |

**Fix:** on ingest, when a feed row's `apply_url` matches a registered adapter's
host, queue it for a detail fetch through that adapter instead of storing an
empty description. Start with Greenhouse/Lever/Ashby/Workable, which is 79 rows
today and grows with every sync.

## Measurement to add

Add a per-source description-coverage line to `stage stats` (or `stage doctor`),
for example:

```
source                 rows   with desc   %
greenhouse              608         608  100%
lever                   167         160   96%   <- lists dropped, see #P0
workday                 685           0    0%   <- detail fetch never runs
```

Without this, a regression like the Lever one is invisible until a downstream
consumer opens the live page and notices a missing sentence.
