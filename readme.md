# tap-azure-devops

A [Singer](https://www.singer.io/) tap that pulls data from the [Azure DevOps REST API](https://learn.microsoft.com/en-us/rest/api/azure/devops/) (API version `7.1`) and writes it to stdout as [Singer spec](https://github.com/singer-io/getting-started/blob/master/docs/SPEC.md) messages.

It covers Azure Repos (repositories, commits, pull requests), Azure Boards (work items), Azure Pipelines (builds, pipelines), teams, and organization entitlements.

## Installation

Requires Python 3.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e .            # add ".[dev]" for the development tools
```

This installs the `tap-azure-devops` command.

## Configuration

Create a `config.json`:

```json
{
  "organization": "my-org",
  "access_token": "<personal-access-token>",
  "start_date": "2024-01-01T00:00:00Z",
  "repository": "ProjectA/repo-one ProjectA/repo-two ProjectB/*"
}
```

| Key | Required | Description |
| --- | --- | --- |
| `organization` | yes | Azure DevOps organization name (the `<org>` in `https://dev.azure.com/<org>`). |
| `start_date` | yes | ISO-8601 timestamp. Incremental streams fetch data from this point on the first run. |
| `access_token` | yes, unless you use Nango | Azure DevOps Personal Access Token. Sent as HTTP Basic auth. |
| `repository` | yes, for repo and project streams | Space-separated list of `Project/Repo` paths. Use `Project/*` to include every repository in a project. URL-encode spaces in names, e.g. `My%20Project/My%20Repo`. The project list for the project-scoped streams comes from this value. |
| `nango_connection_id` | no | Nango connection ID. When it is set together with `nango_secret_key`, the token comes from [Nango](https://www.nango.dev/) instead of `access_token`. |
| `nango_secret_key` | no | Nango secret key. |
| `nango_provider_config_key` | no | Nango provider config key. Defaults to `azure-devops`. |
| `request_timeout` | no | Timeout for each HTTP request, in seconds. Defaults to `300`. |
| `max_file_blob_size` | no | Largest file blob, in bytes, that is downloaded for `file_content`. Larger blobs are skipped. Defaults to `1000000`. |
| `max_blob_cache_bytes` | no | Size limit, in bytes, of the in-memory blob cache. Defaults to `200000000`. |

### Token scopes

The token needs read access to the data you sync:

- **Code (Read)**: repositories, commits, and pull requests
- **Work Items (Read)**: work items. If this scope is missing, the tap logs a warning, skips work items, and syncs the other streams.
- **Build (Read)**: builds and pipelines
- **Project and Team (Read)**: teams and team members
- **Member Entitlement Management (Read)**: user and group entitlements

## Usage

### Quick start

`run.sh` creates a fresh virtualenv, installs the tap, runs discovery, selects every stream with `jq`, and syncs to `data.singer`:

```bash
./run.sh
```

You need a `config.json` in the current directory and `jq` installed.

### Manual

```bash
# Discover the available streams
tap-azure-devops --config config.json --discover > catalog.json

# Mark the streams you want with "selected": true in the catalog, then sync
tap-azure-devops --config config.json --properties catalog.json > output.singer

# Resume from a previous run's state
tap-azure-devops --config config.json --properties catalog.json --state state.json
```

You can pipe the output into any Singer target, for example `| target-jsonl`.

## Streams

Each stream has the primary key `id`, except `commits`, which uses `commitId`.

| Stream | Scope | Replication | Bookmark |
| --- | --- | --- | --- |
| `repositories` | project | full table | — |
| `commits` | repository | incremental | commit date |
| `pull_requests` | repository | incremental | time of the last sync (fetches PRs created or completed since then) |
| ↳ `pull_request_commits` | | child of `pull_requests` | |
| ↳ `pull_request_threads` | | child of `pull_requests` | |
| ↳ `pull_request_comments` | | child of `pull_requests` | |
| ↳ `pull_request_reviews` | | child of `pull_requests` | |
| ↳ `pull_request_files` | | child of `pull_requests` | |
| ↳ `pull_request_work_items` | | child of `pull_requests` | |
| `work_items` | project | incremental | `System.ChangedDate` |
| ↳ `work_item_updates` | | child of `work_items` | |
| ↳ `work_item_comments` | | child of `work_items` | |
| ↳ `work_item_links` | | child of `work_items` | |
| `builds` | project | incremental | build finish time |
| `pipelines` | project | full table | — |
| `teams` | project | full table | — |
| ↳ `team_members` | | child of `teams` | |
| `user_entitlements` | organization | full table | — |
| `group_entitlements` | organization | full table | — |

A child stream only syncs if its parent stream is also selected. If you select a child without its parent, the tap raises an error.

Each project-scoped stream syncs every project that appears in `repository`. The state file stores a separate bookmark for each repository or project.

Schemas are in [`tap_azure_devops/schemas/`](tap_azure_devops/schemas).

## Reliability

- **Retries:** Requests that time out, fail to connect, or return 429, 500, 502, 503, or 504 are retried with exponential backoff, up to 10 attempts. On a 429, the tap waits for the time given in Azure's rate-limit headers.
- **Malformed responses:** A `200` response whose body is truncated, malformed, or empty is retried like a server error.
- **Missing projects:** A 404, or an Azure `ProjectDoesNotExistException` (`VS800075`), skips that project or resource and the sync continues.
- **Nango:** Token requests to Nango are retried on network errors, 429, and 5xx, and honor `Retry-After` up to 60 seconds.
- **Memory:** Binary blobs, and blobs larger than `max_file_blob_size`, are not downloaded. Downloaded blobs are kept in an LRU cache whose size is capped by `max_blob_cache_bytes`.

## Development

```bash
pip install -e ".[dev]"
python -m unittest discover tests
```
