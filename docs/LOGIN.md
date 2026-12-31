# Login and Permissions

When there are no accounts, no login is required on the page, and anyone who can access it can do everything. After the first account is created, everyone must log in; this applies to this host as well. Accounts are per host, so dev and prod hosts each have their own accounts.

Commands do not require login. Anyone who can execute commands on this host can already modify files directly.

## Create Account

Open the page on this host, click "Project settings and users" under "Build" on the left, then select "Users"; if there are no accounts, "Make the first account" is also available at the bottom left. Alternatively, use commands; the password is entered after execution:

| Goal | Command |
| --- | --- |
| First account must be Admin | `clearpipe user add amy` |
| Add others | `clearpipe user add vera --role viewer` |
| One person with two roles | `clearpipe user add otto --role viewer --role operator` |
| Can view original personal data | `clearpipe user change vera --personal on` |
| Change role | `clearpipe user change vera --role builder` |
| Disable, re-enable | `clearpipe user change vera --active off` (`on`) |
| Reset password | `clearpipe user password vera` |
| View all accounts | `clearpipe user list` |

- Passwords must be at least 12 characters. After 5 consecutive incorrect attempts, the account must wait for 1 minute.
- If not used for 12 hours, or logged in for 7 full days, you must log in again. Changes to passwords, roles, or disabling an account take effect immediately.
- At least one active Admin must be maintained.
- Each person can change their password by clicking their own name.

## Roles

| Can do | Viewer | Operator | Builder | Admin |
| --- | --- | --- | --- | --- |
| View pipeline, format, data dictionary, and history | ✓ | | ✓ | ✓ |
| View data: view data, output files, dataset queries | ✓ | | ✓ | ✓ |
| Monitor: view execution status | ✓ | ✓ | ✓ | ✓ |
| Monitor: reconciliation results and numbers on both sides, old and new compared, its report | ✓ | | ✓ | ✓ |
| Start, stop, rerun, backfill, skip; compare old and new, explain a difference | | ✓ | ✓ | ✓ |
| Enable/disable schedule and service | | ✓ | ✓ | ✓ |
| Settle rows that were sent to another system without knowing whether they arrived | | ✓ | ✓ | ✓ |
| Modify design, execute pipeline and test on page | | | ✓ | ✓ |
| Create baseline, restore design | | | ✓ | ✓ |
| Change connection and project settings, install packages | | | | ✓ |
| Manage account, view operation logs | | | | ✓ |

- Viewer is the person performing reconciliation: can see data, but cannot modify anything.
- Operator cannot see data or design, only Monitor. Test data within designs may contain real data, so it is not displayed. If error messages might contain data, only the node is displayed.
- Of a row that may or may not have arrived, the Operator only sees its key (e.g., transaction number) and time. When the key is personal data, those without permission only see the request number. Text in the respondent's reply may contain data, so it is not displayed.
- If one person needs to operate and also view data, they are assigned both Viewer and Operator roles.
- For locked machines ([deploy only](BASELINE.md#deploy-only)), even Builder and Admin cannot modify designs on the page.

## Personal Data

If a column is marked `pii` in `[schema]`, the Viewer only sees the first character and the length; spaces, punctuation, and garbled characters are still displayed: `陳大文` becomes `陳**`, `A123456(7)` becomes `A******(*)` . Thus, the length can be identified even without the original text. To view the original text, the Admin must enable "View original personal data" for that account. Builder and Admin will always see the original text.

| Location | Without permission to view original text |
| --- | --- |
| View data | Masked. Columns calculated from pii columns are treated the same; even if renamed, the result is the same |
| Dataset query | Data is masked before executing SQL, so renaming, calculating, or using `WHERE` to test values will not retrieve the original text. A `~` and a code follow the value; identical values have the same code, so join and count remain correct. To calculate length, use `split_part(column, '~', 1)`. `EXPLAIN` cannot be used |
| Preview output file | Masked. Files must be written by an existing pipeline, otherwise they are not displayed |
| Download output file | If pii columns exist, downloading is not allowed |
| Download a result of "All data" or of a dataset query | Allowed; it is masked as on the page. It is noted in the records |
| A database pipeline that runs SQL of its own | Its data cannot be looked at |
| Error message | Parts containing data will not be displayed |

### token key

`pii_policy = "tokenize"`, `TOKENIZE_PII(…)`, `clearpipe query` and dataset queries without accounts replace personal data with `tok_…`. A token is calculated from a key and the original value; the same value produces the same token.

- Environments other than `dev` must set the environment variable `CLEARPIPE_PII_KEY`, otherwise jobs using tokens will stop and report `NO_TOKEN_KEY`. Pipelines not using tokens are unaffected.
- The key should be a long and random string, such as the output of `openssl rand -hex 32`. Every host in the same environment must use the same key, otherwise tokens will differ. After changing the key, tokens will differ from before.
- In `dev` without this variable, the key that is written in the program is used, and a remark says so. Everybody knows this key, so these tokens cannot protect real data: values like ID numbers can be calculated back from the token within seconds.

Columns not marked as `pii` will not be masked, so they must be specified in `[schema]`. If the project is configured with `[defaults] pii_propagation = false`, it will not follow pii and thus will not be masked.

Without accounts it is as it always was: viewing data and dataset queries will mask pii, while output files will show the original values.

## Operation Logs

The bottom half of the "Users" page lists who, when, from which address, what was done, and whether it was successful, including failed logins, viewing, and downloading data. Passwords, data, or SQL content are not logged; dataset queries only log the name.

Who changed the design is written on that [version in the history](HISTORY.md). If files are modified by other programs, it will not be known who did it.

## Open to other hosts

Use `clearpipe ui --host 0.0.0.0`. Encryption is mandatory after an account is set up, otherwise it will not start. Write in the home `config.toml`:

```toml
cert = "server.pem"
key = "server.key"
```

- Paths are relative to the home folder, or you can write the full path.
- When a server in front already does HTTPS, write `plain_http = true` instead of the certificate.
- You can also enable it without an account, but a warning will be issued during startup because anyone who connects can do everything.
- If the first account is made while the pages are already open to other machines, restart ClearPipe so that the rule about encryption applies.
- The page allows a maximum of 128 concurrent connections. Connections will be disconnected if no request is sent within 30 seconds, so connections that send nothing cannot hold a place.
- When external systems call `POST /api/schedule/notify` without logging in, a key must be used. Set at least 16 characters in the `CLEARPIPE_NOTIFY_KEY` environment variable; the caller sends it using `Authorization: Bearer <key>`. `callback` does not require a key and has its own ID for each call.

## Limitations

- Pipelines written by a Builder can write data to any location where the system user running ClearPipe has write access. Roles can prevent mistakes and clarify responsibilities, but they cannot isolate untrusted Builders.
- If tests within a pipeline are copied from real data, the Viewer will see the original content.
- Whether the output file contains pii is determined by the current pipeline. If a pipeline later drops `pii`, its old files are no longer masked either.
- For bad rows in a database sink, `_reject_reason` may reference the original value. "View data" is masked, but if you write this column to a file or dataset, you must mark it as `pii` yourself.

Accounts are stored in `accounts.db` in the home directory, which only the system user running ClearPipe can read and write. It is not within the project, so it will not enter git, history, or installation packages. Passwords and logins only store hash values.
