## What Problem This Solves

Slacrawl PR authors still receive older guidance, while the December 7 template asks for clearer context, impact, reasoning, and honest verification. Hannes requested an exact synchronization with that frozen version.

## User Impact

PR authors get the requested December 7 guidance. There is no change to Slack archiving or the CLI. The existing mandatory “Allow edits from maintainers” rule remains in `CONTRIBUTING.md`, where the new template directs authors for fork edits.

## Why This Change Was Made

Copying the frozen template without adapting its wording makes synchronization verifiable by Git blob identity. Its OpenClaw examples are intentionally preserved. Only the existing mandatory rule moves; this does not add policy gates or copy the author guide.

## Evidence

- The template matches [the frozen source](https://github.com/openclaw/openclaw/blob/71409ad27f1212c5682f4e7f3e0191f50639e35a/.github/pull_request_template.md) byte-for-byte: Git blob `845062eb5dae8101e67cf428923310aa316fd3ed`.
- A repository search found no literal consumers of the template path or headings. The four visible headings and rendered template layout are unchanged.
- The earlier template efforts #325 and #338 are closed; #338 is merged. No open template synchronization PR was found.
- `git diff --check` passes. Dependency verification, tidy check, formatting, vet, vulnerability check, dead-code analysis, and workflow lint have passed locally. The race-enabled suite is still running; smoke and snapshot results are not yet available.
- No tests, generated images, verification scripts, or toolchains are included in the commit. This is documentation-only; no new test is necessary.

### Before

![Before: existing Pull Requests section](.openclaw/tmp/pr-template-dec07/before.png)

### After

![After: existing maintainer-edit rule preserved in CONTRIBUTING](.openclaw/tmp/pr-template-dec07/after.png)

Sanitized local Markdown renders of the actual `CONTRIBUTING.md` Pull Requests section, using the same renderer and 1000×600 viewport. Before: `5baf321d507eff4ffea3f9e6ed128c1ae6fec7a3`; after: this PR. These are rendered-document comparisons, not GitHub-composer or application screenshots.

Requested by @hannesrudolph; implemented and verified with RoboClaw.

## Work sessions

Linked for team reference; these sessions aren’t public.

- [Discussion, implementation and verification](https://team.openclaw.ai/chat/roboclaw/~key/dashboard/85d771ee-02a4-442d-95cb-0747e01e2fb6)
