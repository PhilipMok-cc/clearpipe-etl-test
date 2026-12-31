# Security

## Report a problem

Please do not open a public issue. Use **Security → Report a vulnerability** on the page of this
repository; only the maintainer sees it. Say which version you use, what you did and what happened.
Leave out real data and passwords.

This is a small project. There is no promised time for an answer, and only the newest release gets fixes.

## What to know before you use it

- **Without accounts, the page is for you alone.** It listens on your own machine. Before other people can
  reach it, turn on sign-in and put it behind HTTPS. See [docs/LOGIN.md](docs/LOGIN.md).
- **Whoever may edit pipelines can run commands.** Pipelines can call scripts, as the user that runs
  ClearPipe. Give the editor role only to people who may do that, and run ClearPipe as an ordinary user.
- **Passwords stay out of the files.** Connections name an environment variable; see
  [demo/connections.toml.example](demo/connections.toml.example).
- **Personal data** is masked only where a column is marked `pii`. Output files are not encrypted.
- **The downloads are not signed.** Compare the SHA-256 on the Releases page.

## Known weaknesses in libraries

None of the libraries in this version has a known vulnerability that affects ClearPipe, as far as we know
(December 2026). `chrono`, `chrono-tz` and `humantime` are no longer maintained by their authors.
