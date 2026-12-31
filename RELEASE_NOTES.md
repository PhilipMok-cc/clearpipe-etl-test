# ClearPipe ETL 0.1.0

The first public version. It is early: try it with copies of your data, not in production.

**One executable file, about 140 to 170 MB, and nothing else to install.** The designer, the scheduler, the engine and
the API server are all inside. One exception: to connect to Db2, you add IBM's own client.

## Downloads

| System | File | Tried |
| --- | --- | --- |
| macOS, Apple silicon | `clearpipe-etl-0.1.0-macos-arm64.zip` | on one Mac, macOS 27 |
| Windows 10 and 11, 64-bit | `clearpipe-etl-0.1.0-windows-x64.zip` | on one Windows computer |
| Linux x64, glibc 2.28 or newer | `clearpipe-etl-0.1.0-linux-x64.tar.gz` | **only in containers of AlmaLinux 8 and Ubuntu 20.04, not on a real server** |

Linux means RHEL or AlmaLinux 8, Debian 10, Ubuntu 20.04, or newer; not ARM and not Alpine.
[How to use it on a server](https://github.com/PhilipMok-cc/clearpipe-etl/blob/main/docs/LINUX.md). For Intel Macs, build it from source. The SHA-256 of each file is beside it.

The downloads are not signed, so your system warns the first time;
[how to open them](https://github.com/PhilipMok-cc/clearpipe-etl-demo#the-first-time-you-open-it).
Films and examples are in [clearpipe-etl-demo](https://github.com/PhilipMok-cc/clearpipe-etl-demo).

## What is in it

Pipelines as Markdown files, edited as text or as a picture; tests and reconciliations that stop a bad
result; schedules with calendars, backfill and corrected files; services (API, arriving files, Kafka);
history and packages; a data dictionary; accounts with four roles. Pages in English, Chinese and Japanese.

## Not proven yet

- PostgreSQL, MySQL, MariaDB, SQL Server, Oracle, Db2, S3-compatible storage, SFTP and Kafka were tried
  against test servers only, some of them without encryption. Never against AWS itself.
- E-mail and Teams alerts were never sent for real.
- Several machines together were only tried as several processes on one machine.
- Mainframe files were tried with files we made ourselves.
- S3 uses a newer library since the last try against a server; only the automatic tests ran after that.
