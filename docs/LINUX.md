# On a Linux server

One program for 64-bit Intel and AMD. It needs no desktop and nothing else to install.

| Works with | Does not work with |
| --- | --- |
| glibc 2.28 and newer: RHEL, AlmaLinux, Rocky 8 and newer; Debian 10 and newer; Ubuntu 20.04 and newer; Amazon Linux 2023 | RHEL and CentOS 7, Amazon Linux 2, Alpine (no glibc), ARM |

Tested on Ubuntu 24.04, on a machine of GitHub, and in a clean container of AlmaLinux 8; not on a server in use.

## Install

For your own user, with one line, which also compares the SHA-256:

```bash
curl -fsSL https://raw.githubusercontent.com/PhilipMok-cc/clearpipe-etl/main/install.sh | sh
```

Or by hand:

```bash
sha256sum clearpipe-etl-0.2.0-linux-x64.tar.gz
tar xzf clearpipe-etl-0.2.0-linux-x64.tar.gz
cd clearpipe-etl-0.2.0-linux-x64
./clearpipe ui
```

The first line prints the SHA-256 of the file. Compare it with the one that the [Releases page](https://github.com/PhilipMok-cc/clearpipe-etl/releases) shows for it before you go on.

The first start makes a home folder with a project and says where: `clearpipe` in your own home folder. Root uses `/var/lib/clearpipe`. When that folder is set up, or an administrator lets you write to it, it is the home folder of the machine and everybody uses it. To choose another one, set `CLEARPIPE_HOME` or use `--home`.

So do not start it with `sudo` for a try: that sets up the folder of the machine, which your own account cannot write to ("Permission denied"). If it happened, set `CLEARPIPE_HOME="$HOME/clearpipe"`, or have root remove `/var/lib/clearpipe` when nothing in it is needed.

`Ctrl+C` stops it. To keep it running, see [As a Linux service](PROJECTS.md#as-a-linux-service).

## More than one machine

Several servers can share the work: they use the same project folder on a shared disk, and each further one runs `clearpipe worker`. [Running the schedule on multiple machines](WORKERS.md) has the steps. So far this was only tried with several virtual machines on one Mac.

## Daily backup

Off until you turn it on in `clearpipe.toml`, together with the cleaning of old records. See [BACKUP.md](BACKUP.md).

## Open the pages from your own computer

The server needs no browser. `ui --open` on a server without one starts all the same. Without `--host`, only the server itself can reach the pages.

**Through SSH.** Nothing is opened to the network. On your own computer:

```bash
ssh -L 7421:127.0.0.1:7421 you@server
```

Keep it open, and go to <http://127.0.0.1:7421> in your browser.

**For several people.** Make an account first, on the server:

```bash
./clearpipe user add amy
```

Write `cert` and `key` in `config.toml` of the home folder ([LOGIN.md](LOGIN.md#open-to-other-hosts)), then start with `./clearpipe ui --host 0.0.0.0` and open `https://server:7421`.

Without the pages, everything works from the command line: [CLI.md](CLI.md).

## Encrypted connections

Databases, S3 and web services with a certificate need the list of trusted authorities of the system. Servers have it; very small container images may not: install the package `ca-certificates`.
