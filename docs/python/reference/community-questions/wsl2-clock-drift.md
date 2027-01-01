---
title: Why do my ticking tables stall on WSL 2?
---

_I'm running Deephaven on WSL 2. My [ticking tables](../../conceptual/table-types.md) seem to stop ticking at random, and I sometimes see warnings like `System clock's jumped back by ~13 sec` from my IDE or `Time jumped backwards, rotating` in `journalctl`. What's going on?_

Your ticking tables stall because the WSL 2 clock periodically steps backward. This comes from how WSL 2 keeps time, not from a problem with Deephaven or your distro. Anything that assumes the clock only moves forward misbehaves, including TLS, `apt`'s freshness checks, and log timestamps. In Deephaven, tables that add rows based on the clock, such as [time tables](../../how-to-guides/time-table.md), can stop adding rows until the clock catches up to where it was.

Three things affect the clock:

- **Hyper-V TimeSync**: WSL 2 runs every distro inside one Linux virtual machine, called the guest. Every five seconds, Hyper-V TimeSync copies the Windows time into the guest.
- **The guest's NTP daemon**: `systemd-timesyncd`, on Ubuntu 24.04 and earlier, adjusts the guest's clock to match public NTP servers.
- **The Windows time service**: `w32time` sets the Windows clock. By default, it polls `time.windows.com` only once a week, so the Windows time is often off by several seconds.

When Hyper-V TimeSync and the NTP daemon disagree, they take turns resetting the guest's clock, which can jump back and forth by 10–20 seconds.

Ubuntu 25.10 and later use `chrony` instead, which [doesn't change the clock inside WSL](https://documentation.ubuntu.com/wsl/latest/explanation/time-sync/) unless you configure it to. If you haven't, Option 1 has nothing to turn off, so use Option 2.

There are two ways to stop this. Pick one.

## Option 1: disable NTP inside WSL (quickest)

Run inside your WSL 2 distro:

```bash
sudo timedatectl set-ntp false
```

Your WSL 2 distro now takes its time from Windows, which is usually within a few seconds of correct. That is fine for development. It is not good enough if you need accurate time for cryptography or for matching up logs across hosts.

## Option 2: give Windows an accurate clock (recommended)

Tighten `w32time` on the Windows host so it tracks real NTP within milliseconds. The Windows time that Hyper-V TimeSync copies into WSL 2 then matches the time your distro's NTP daemon sets, so the two stop overriding each other. Run the following in an **elevated** PowerShell:

```powershell
w32tm /config /manualpeerlist:"time.cloudflare.com,0x9 time.nist.gov,0x9 pool.ntp.org,0x9" /syncfromflags:manual /update
Set-ItemProperty -Path "HKLM:\SYSTEM\CurrentControlSet\Services\W32Time\TimeProviders\NtpClient" -Name "SpecialPollInterval" -Value 3600 -Type DWord
Set-ItemProperty -Path "HKLM:\SYSTEM\CurrentControlSet\Services\W32Time\Config" -Name "MaxAllowedPhaseOffset" -Value 0 -Type DWord
Set-Service w32time -StartupType Automatic
Restart-Service w32time
w32tm /resync /rediscover
```

The `MaxAllowedPhaseOffset` setting controls how `w32time` corrects the clock. It can **step** the clock, which means setting it to the correct time at once, or **slew** it, which means running it slightly fast or slow until it catches up. By default, `w32time` slews when the clock is off by less than 1 second. That correction can be too slow to overcome the clock's natural drift, so the clock can stay 700 ms off NIST indefinitely while `w32time` reports "successfully synced". A value of `0` makes `w32time` always step, which is what you want for a workstation. This doesn't make the clock jump around on noisy samples, because `w32time` rejects obviously bad samples first.

The `Set-Service ... -StartupType Automatic` line is required. By default `w32time` only runs for a few seconds per week (triggered by a scheduled task), so `SpecialPollInterval` has no effect unless the service stays running. The `Set-ItemProperty` calls fail with a registry access error if the shell isn't elevated.

## Verify the fix

On the Windows host, measure the actual offset to a stratum-1 NTP server, which is a server connected directly to a reference clock:

```powershell
w32tm /stripchart /computer:time.nist.gov /samples:5 /dataonly
```

You want single-digit-millisecond offsets and low jitter between samples. Healthy output looks like this:

```text
22:38:01, +00.0017001s
22:38:03, +00.0019795s
22:38:05, +00.0022397s
22:38:07, +00.0017654s
22:38:09, +00.0020052s
```

This output is about 2 ms off NIST with about 0.5 ms of jitter, which is the gold standard for software NTP over the public internet.

Three other `w32tm` commands are useful for diagnosis:

```powershell
w32tm /query /status         # Stratum, source, last sync time
w32tm /query /configuration  # Effective settings
w32tm /query /peers          # Per-peer reachability
```

In `/status`, you want a low `Stratum` (one more than your source's, so `2` for `time.nist.gov`), a recent `Last Successful Sync Time`, and a `Source` matching one of your configured servers — not `Local CMOS Clock` or `Free-running System Clock`.

In `/configuration`, check the `NtpClient` section for `SpecialPollInterval: 3600` and the `NtpServer:` line listing all three peers with `,0x9`.

Inside WSL 2:

```bash
timedatectl
date                                  # eyeball comparison to Windows
journalctl | grep -i "time jumped"
```

If you chose Option 1, `NTP service: inactive` is correct. If you chose Option 2 and left your distro's NTP daemon running, you want `NTP service: active` and `System clock synchronized: yes`. If you turned the daemon off earlier to try Option 1, run `sudo timedatectl set-ntp true` to turn it back on. Either way, new `time jumped` log entries should stop accumulating.

## Things that look broken but aren't

A few `w32time` quirks that confuse people:

- **`Poll Interval: 10 (1024s)` in `/status` even though you set `SpecialPollInterval=3600`.** The `/status` display shows `MinPollInterval`, the shortest interval `w32time` is allowed to poll at, not how often it actually polls. To check the real setting, run `w32tm /query /configuration`. If it shows `SpecialPollInterval: 3600`, you're polling hourly, whatever `/status` says. You can also watch `Last Successful Sync Time` advance in steps of about 3600 seconds.
- **`Root Dispersion` starts at several seconds.** That's `w32time`'s pessimistic uncertainty estimate, not your actual offset. It settles to low single-digit seconds over a day. Your real offset is what `/stripchart` reports.
- **No `Phase Offset` line in `/status` output.** It's not consistently present across Windows builds. Use `/stripchart` for direct measurement.

## References

- [Time synchronization for Ubuntu on WSL](https://documentation.ubuntu.com/wsl/latest/explanation/time-sync/)
- [microsoft/WSL#12765 — `hv_utils.timesync_implicit=0` not honored](https://github.com/microsoft/WSL/issues/12765)
- [Windows Time Service technical reference](https://learn.microsoft.com/en-us/windows-server/networking/windows-time-service/windows-time-service-tools-and-settings)

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
