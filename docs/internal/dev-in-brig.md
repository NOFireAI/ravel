# Develop Ravel in a Brig sandbox

You can run Claude Code on Ravel inside a [Brig](https://github.com/brig-sh/brig)
microVM. The sandbox has the Rust toolchain `rust-toolchain.toml` names,
cargo-nextest, cargo-deny, Node for the TypeScript SDK, and a crates.io
registry filled for `Cargo.lock`. Your Claude login and your GitHub token stay
on the host: Brig's broker adds them to requests on the way out.

Each piece of work gets its own clone and its own sandbox, with 8 vCPUs and
12 GB of memory.

## Run one sandbox at a time

Each ticket's clone builds into its own `target/brig/` on your Mac's disk,
and nothing is shared between clones. A first build writes 54 to 70 GB. A
full disk stops commands in every session on the Mac, not only the
sandbox.

So the make targets refuse in these cases:

| Check | Targets | Refuses when | To run anyway |
| --- | --- | --- | --- |
| Free disk, clone not built yet | `brig-new`, `brig`, `brig-shell`, `brig-update` | less than 70 GB free | `RAVEL_BRIG_MIN_FREE_GB=<n>` |
| Free disk, clone built before | `brig`, `brig-shell`, `brig-update` | less than 20 GB free | `RAVEL_BRIG_WARM_FREE_GB=<n>` |
| Another Ravel sandbox | `brig`, `brig-shell`, `brig-update` | one is running, or `brig --json ls` fails | `RAVEL_BRIG_ALLOW_PARALLEL=1` |

`make brig-new` boots nothing, so it makes a clone while another sandbox
runs.

Nothing removes a clone for you. When a ticket merges, remove its sandbox and
its clone:

```sh
make brig-rm NAME=4405-brig
rm -rf ../store-brig/4405-brig
```

## Set up once

1. Install brig from the main channel. The released v0.5.2 cannot run a
   Brigfile target.

   ```sh
   brew install --cask brig-sh/brig/brig@main
   ```

2. Log in to the GitHub container registry, if the `ravel-dev` image is not
   public: `docker login ghcr.io` with a token that has `read:packages`.

3. Store the two secrets the routes send:

   ```sh
   make brig-login
   ```

   This runs `brig secret import claude-code`, which stores
   `claude-credentials`, and then asks for `ravel-gh-token`. Make that a
   fine-grained token on `NOFireAI/ravel` with these permissions and no
   others:

   | Permission | Access |
   | --- | --- |
   | Contents | Read and write |
   | Pull requests | Read and write |

   Leave Workflows off. With it, a branch pushed from the guest could add a
   workflow that runs with the repository's secrets.

## Work on a ticket

Run these from your primary checkout or a worktree:

```sh
make brig-new NAME=4405-brig       # clone origin/main to ../store-brig/4405-brig, branch 4405-brig
make brig NAME=4405-brig           # Claude Code in that clone's sandbox
```

| Command | What it does |
| --- | --- |
| `make brig NAME=x ARGS=--continue` | Passes arguments to `claude` |
| `make brig-shell NAME=x` | A login shell in the sandbox instead of Claude Code |
| `make brig-plan NAME=x` | Shows what a run gets, and boots nothing |
| `make brig-stop NAME=x` | Stops the sandbox. The guest home and the clone stay |
| `make brig-rm NAME=x` | Removes the sandbox and its guest home. The clone stays |
| `make brig-update NAME=x` | Removes the sandbox, pulls the newest image, and runs |

`IMAGE=ghcr.io/nofireai/ravel-dev:sha-<sha7>` on any of these runs another
build of the image. Set `RAVEL_BRIG_CLONES` to keep clones somewhere other
than `../store-brig`.

## Inside the sandbox

- Gates run as on the host: `scripts/gates.sh -p <crate>`, `cargo nextest
  run -p <crate>`. Scoped gates diff against `origin/main`, so fetch it
  first when the clone is old.
- Build output goes to `target/brig/` in the clone, on host disk (see
  [Run one sandbox at a time](#run-one-sandbox-at-a-time)). The full
  merge-tier gate, with its feature lanes, can need 188 GB per clone, so
  leave it to CI.
- `CARGO_BUILD_JOBS` is 4, because the guest has no swap and several
  large test binaries linking at once can run it out of memory. Try
  `CARGO_BUILD_JOBS=8` for a lighter build. If a link is killed with
  signal 9, go back to 4.
- `git push` works on `origin`. Open, review and merge the pull request on
  the host.
- `gh` sees the API route as an Enterprise host, so name the repository:
  `gh pr view 123 -R github-api.brig.internal/NOFireAI/ravel`. It can read,
  reply to review threads and resolve them. It cannot comment, review, open,
  close or merge.

The sandbox reaches crates.io, `static.rust-lang.org` and the npm registry
directly. Everything else is refused, apart from GitHub and Anthropic
through the routes.

## When Claude Code hangs

If `claude` in the sandbox prints nothing and never answers, check the
broker on the host:

```sh
brig doctor
```

`refresh failing: claude-credentials` means brig's copy of your Claude login
is stale. Claude Code sessions on the host refresh the same login, and the
refresh can leave brig's copy unusable. Import the current login, then stop
the sandbox so the next run starts a new broker:

```sh
brig secret import claude-code
make brig-stop NAME=4405-brig
make brig NAME=4405-brig
```

## The review target

`brig run --target review` starts a sandbox for one code review: the commit
under review checked out detached, with the Rust toolchain. The review agent
reads the diff against the merge base and the files, and runs one crate's
tests. CI owns the build, lint and the full test suite. The target differs
from `dev` in four ways: it uses `.brig/review-profile.yaml`, it uses the one
policy `review-egress` (`.brig/review-egress.yaml`, default-deny egress to
`index.crates.io` and `static.crates.io`, no routes, no credential), it runs
`scripts/brig-review.sh`, and it boots with 4 vCPUs and 12288 MB.

The image carries the script as `/usr/local/bin/brig-review`, for a sandbox
that mounts no checkout. That copy comes from `main`: a pull request that
edits the script is reviewed with the published one. `brig run --target
review` runs the copy in your checkout.

```sh
brig-review --commit <sha> --base-ref <ref> --prompt-url <url> \
  --git-remote-url <url> --model-base-url <url> -- <claude args...>
```

| Option | Variable | Meaning |
| --- | --- | --- |
| `--commit` | `FLEET_COMMIT_SHA` | The commit under review |
| `--base-ref` | `FLEET_BASE_REF` | The branch the commit is reviewed against |
| `--prompt-url` | `FLEET_PROMPT_URL` | Where the prompt is fetched from |
| `--git-remote-url` | `FLEET_GIT_REMOTE_URL` | The git remote that holds the commit |
| `--model-base-url` | `ANTHROPIC_BASE_URL` | The model endpoint |
| none | `FLEET_SESSION_TOKEN` | Bearer token for the prompt service and the git remote |
| none | `ANTHROPIC_AUTH_TOKEN` | The model token |

All seven values are required, and the script accepts neither token as an
argument. The five plain values travel as arguments because Brig replaces
every environment value of 4 bytes or more with `[masked]` in the command's
output, which would cut every `main` out of a review of a branch against
`main`. An option wins over its variable, and the variable is used when the
option is missing. When the first argument is neither one of the five options
nor `--`, every argument goes to `claude` and all seven values come from the
environment.

The script fetches the prompt into a mode 0600 file, then fetches the commit
and the base branch at depth 200, doubling the depth up to 3200 until
`git merge-base` succeeds. Before it starts `claude -p` on the prompt, it
drops `FLEET_SESSION_TOKEN`, `FLEET_PROMPT_URL` and the git credential helper
and replaces its own shell, so the agent has no git credential. The new shell
also checks out the commit and runs `rustc --version` and `cargo --version`,
because a commit can point both at programs of its own. The agent
still holds `ANTHROPIC_AUTH_TOKEN`, which it needs to call the model. The
exit code is claude's.

Build output goes to a `target/` directory beside the checkout, in the
guest's temporary directory, and is removed when `claude` exits. The guest
root disk is 16 GiB, so a crate with a large dependency tree may not fit. A commit whose
`rust-toolchain.toml` names a toolchain the image lacks is still reviewed,
but the sandbox cannot download the toolchain, so the review cannot build or
test.

A repository profile cannot bind a host environment variable, so the host
that runs the target forwards the two tokens with `BRIG_FORWARD_ENV`:

```sh
export FLEET_SESSION_TOKEN=... ANTHROPIC_AUTH_TOKEN=...
export BRIG_FORWARD_ENV="FLEET_SESSION_TOKEN ANTHROPIC_AUTH_TOKEN"
brig config --target review     # what the target resolves to, boots nothing
brig run --target review -f Brigfile -- scripts/brig-review.sh \
  --commit <sha> --base-ref main --prompt-url https://... \
  --git-remote-url https://github.com/NOFireAI/ravel.git \
  --model-base-url https://... --
```

The egress policy must also allow the hosts of the prompt URL, the git remote
and the model. On a managed host, the host's own policy allows them.
`scripts/brig-review.test.sh` runs the script against a local repository with
no Brig and no network.

## Limits

- Brig runs no containers in the guest. `make rustfs`, `make quickstart`,
  `make demo` and the kind targets work on the host only.
- A linked git worktree does not work as the project: its `.git` file names
  a directory the sandbox does not mount. Use `make brig-new`.
- Writes outside the project and the guest home are lost at `brig stop`.
  The image's registry and toolchain come back at the next run. Crates
  fetched past the image's `Cargo.lock` are fetched again.
- Your `~/.claude` skills and memory are not in the guest. Use the sandbox
  to implement; review and land on the host.
- Any guest process can push to any branch the token can write, force-push
  included, for the 12 hours a route token lasts. Branch protection covers
  `main` only. The token's scope is the limit.
- The guest can write anything in the clone, including `.git/hooks`,
  `.git/config`, `Makefile`, `scripts/`, `Brigfile` and `.brig/*.yaml`.
  - Do not run host git or `make` inside a sandbox clone. `scripts/brig.sh`
    refuses to run from one, so the host side always comes from your own
    checkout.
  - The next `make brig` boots the clone's `Brigfile` and the profile and
    policies it names. Brig's approval covers those files by sha256, with
    the egress rules and the routes they resolve to, so a run after the
    guest has changed any of them asks you to approve again. Read the plan
    before you approve: a wider egress list or route rule shows up there.
    The approval does not cover the bytes behind the image tag.
- The Brigfile format is `v1alpha1`, with no compatibility promise. After
  you update brig, run `brig config --target dev -f <clone>/Brigfile`.

## Files

| File | What it holds |
| --- | --- |
| `Brigfile` | The `dev` and `review` targets: profile, policies, size and arguments |
| `.brig/profile.yaml` | The image, the guest environment and the denied keys |
| `.brig/egress.yaml`, `.brig/claude.yaml`, `.brig/github.yaml` | The egress list and the routes |
| `.brig/Dockerfile`, `.brig/check-image.sh` | The guest image and its check, built by `.github/workflows/brig-image.yml` |
| `scripts/brig.sh` | The host side of the `make brig*` targets |
| `scripts/brig-dev.sh` | The guest side: the environment, then Claude Code or a shell |
| `.brig/review-profile.yaml`, `.brig/review-egress.yaml` | The `review` target's profile and egress list |
| `scripts/brig-review.sh`, `scripts/brig-review.test.sh` | The guest side of `review`, and its cases |
