//! Linux procfs/cgroup-v2 collection. Never reads argv, environ or process
//! memory.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs,
    path::{Component, Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};

use crate::model::{metric, now_ms, Entity, Event, Metrics, Process, Snapshot};

#[derive(Clone, Debug)]
struct ProcStat {
    pid: u32,
    ppid: u32,
    name: String,
    state: String,
    ticks: u64,
    start: u64,
    threads: u64,
    minor: u64,
    major: u64,
    rss_pages: u64,
    virtual_bytes: u64,
}

fn parse_stat(line: &str) -> Option<ProcStat> {
    let open = line.find('(')?;
    let close = line.rfind(')')?;
    let fields: Vec<_> = line.get(close + 1..)?.split_whitespace().collect();
    let number = |index: usize| fields.get(index)?.parse::<u64>().ok();
    Some(ProcStat {
        pid: line[..open].trim().parse().ok()?,
        ppid: u32::try_from(number(1)?).ok()?,
        name: line[open + 1..close].to_string(),
        state: fields.first()?.to_string(),
        ticks: number(11)?.checked_add(number(12)?)?,
        start: number(19)?,
        threads: number(17)?,
        minor: number(7)?,
        major: number(9)?,
        virtual_bytes: number(20)?,
        rss_pages: number(21)?,
    })
}

fn numbers(text: &str) -> BTreeMap<String, u64> {
    text.lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let key = fields.next()?.trim_end_matches(':').to_owned();
            let number = fields.next()?.parse::<u64>().ok()?;
            let multiplier = if fields.next() == Some("kB") { 1024 } else { 1 };
            Some((key, number.saturating_mul(multiplier)))
        })
        .collect()
}

fn read_numbers(path: impl AsRef<Path>) -> Option<BTreeMap<String, u64>> {
    fs::read_to_string(path).ok().map(|s| numbers(&s))
}

fn safe_cgroup(root: &Path, value: &str) -> Option<PathBuf> {
    let relative = Path::new(value.strip_prefix('/')?);
    if relative
        .components()
        .any(|c| !matches!(c, Component::Normal(_)))
    {
        return None;
    }
    Some(root.join(relative))
}

fn is_monitored_service_unit(name: &str) -> bool {
    let name = name.strip_suffix(".service").unwrap_or(name);
    (name == "llm-access" || (name.starts_with("llm-access-") && name != "llm-access-monitor"))
        || name == "juicefs-llm-access"
        || name == "juicefs-llm-access-usage"
        || is_http_cli_service(name)
}

fn is_http_cli_service(name: &str) -> bool {
    name == "http-client-cli"
        || name.starts_with("http-client-cli-")
        || name.starts_with("http-client-cli@")
        || name == "http-proxy-cli"
        || name.starts_with("http-proxy-cli-")
        || name.starts_with("http-proxy-cli@")
}

fn is_http_cli_process(name: &str) -> bool {
    matches!(name, "http-client-cli" | "http-proxy-cli")
}

fn is_monitored_process(name: &str) -> bool {
    name == "llm-access"
        || (name.starts_with("llm-access-") && name != "llm-access-monitor")
        || name == "juicefs"
        || is_http_cli_process(name)
}

fn is_external_network_interface(name: &str) -> bool {
    !(name == "lo"
        || name.starts_with("docker")
        || name.starts_with("br-")
        || name.starts_with("bridge")
        || name.starts_with("veth")
        || name.starts_with("virbr")
        || name.starts_with("cni")
        || name.starts_with("flannel"))
}

fn process_name(proc_path: &Path, stat: &ProcStat) -> String {
    fs::read_link(proc_path.join("exe"))
        .ok()
        .and_then(|p| {
            p.file_name().map(|s| {
                s.to_string_lossy()
                    .trim_end_matches(" (deleted)")
                    .to_owned()
            })
        })
        .unwrap_or_else(|| stat.name.clone())
}

fn service_unit(cgroup: &str) -> Option<String> {
    cgroup
        .split('/')
        .find(|segment| segment.ends_with(".service") && is_monitored_service_unit(segment))
        .map(str::to_owned)
}

fn service_family(service: &str, process_name: &str) -> Option<&'static str> {
    let service = service.strip_suffix(".service").unwrap_or(service);
    if is_http_cli_process(process_name) || is_http_cli_service(service) {
        return Some("http_client_cli");
    }
    if is_monitored_service_unit(service) && !service.starts_with("juicefs-") {
        return Some("llm_access");
    }
    if service.starts_with("juicefs-") || process_name == "juicefs" {
        return Some("juicefs");
    }
    None
}

/// Counter identity includes boot ID and process start ticks. Rollbacks, first
/// observations and counter disappearance all invalidate the rate baseline.
#[cfg_attr(test, derive(Default))]
pub(crate) struct Collector {
    proc: PathBuf,
    sys: PathBuf,
    ticks_per_second: f64,
    page_bytes: u64,
    previous: HashMap<String, (u64, Instant)>,
    current_counters: HashMap<String, (u64, Instant)>,
    previous_cpus: HashMap<String, Vec<u64>>,
    previous_processes: BTreeMap<String, Process>,
    initialized: bool,
    extras: BTreeSet<String>,
    pss: HashMap<String, (Instant, BTreeMap<String, u64>, i64)>,
    pss_interval: Duration,
}

impl Collector {
    pub(crate) fn new(extras: Vec<String>, pss_interval: Duration) -> Result<Self> {
        anyhow::ensure!(cfg!(target_os = "linux"), "llm-access-monitor requires Linux procfs");
        // SAFETY: sysconf takes an integer constant and does not dereference pointers.
        let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
        // SAFETY: same sysconf contract as above.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        anyhow::ensure!(ticks > 0 && page > 0, "cannot determine kernel accounting units");
        Ok(Self {
            proc: PathBuf::from("/proc"),
            sys: PathBuf::from("/sys"),
            ticks_per_second: ticks as f64,
            page_bytes: page as u64,
            previous: HashMap::new(),
            current_counters: HashMap::new(),
            previous_cpus: HashMap::new(),
            previous_processes: BTreeMap::new(),
            initialized: false,
            extras: extras.into_iter().collect(),
            pss: HashMap::new(),
            pss_interval,
        })
    }

    fn rate(&mut self, key: String, value: Option<u64>, at: Instant) -> Option<f64> {
        let value = value?;
        self.current_counters.insert(key.clone(), (value, at));
        let (old, time) = self.previous.get(&key)?;
        let elapsed = at.duration_since(*time).as_secs_f64();
        (elapsed > 0.0)
            .then(|| value.checked_sub(*old).map(|d| d as f64 / elapsed))
            .flatten()
    }

    pub(crate) fn sample(&mut self) -> Result<Snapshot> {
        let at = Instant::now();
        let timestamp = now_ms();
        let stat = fs::read_to_string(self.proc.join("stat")).context("read /proc/stat")?;
        let mem = read_numbers(self.proc.join("meminfo")).context("read /proc/meminfo")?;
        let boot_id = fs::read_to_string(self.proc.join("sys/kernel/random/boot_id"))?
            .trim()
            .to_owned();
        let mut snapshot = Snapshot {
            schema_version: 1,
            host: fs::read_to_string(self.proc.join("sys/kernel/hostname"))?
                .trim()
                .to_owned(),
            kernel: fs::read_to_string(self.proc.join("sys/kernel/osrelease"))?
                .trim()
                .to_owned(),
            boot_id,
            sampled_at_ms: timestamp,
            sample_duration_ms: 0,
            cpu_count: 0,
            metrics: Metrics::new(),
            cpus: vec![],
            processes: vec![],
            cgroups: vec![],
            disks: vec![],
            networks: vec![],
            filesystems: vec![],
            events: vec![],
            warnings: vec![],
        };
        self.current_counters.clear();
        let mut current_cpus = HashMap::new();
        for line in stat.lines().filter(|line| line.starts_with("cpu")) {
            let mut words = line.split_whitespace();
            let name = words.next().unwrap_or_default();
            // Guest time is already included in user/nice: count only fields 1..8.
            let values: Vec<u64> = words.take(8).filter_map(|s| s.parse().ok()).collect();
            let metrics = cpu_metrics(self.previous_cpus.get(name).map(Vec::as_slice), &values);
            current_cpus.insert(name.to_owned(), values);
            if name == "cpu" {
                snapshot.metrics.extend(metrics);
            } else {
                snapshot.cpus.push(Entity {
                    id: name.into(),
                    label: name.into(),
                    metrics,
                });
            }
        }
        snapshot.cpu_count = snapshot.cpus.len();
        self.previous_cpus = current_cpus;
        for (field, name) in [
            ("MemTotal", "memory_total_bytes"),
            ("MemAvailable", "memory_available_bytes"),
            ("MemFree", "memory_free_bytes"),
            ("Cached", "memory_cached_bytes"),
            ("Buffers", "memory_buffers_bytes"),
            ("Slab", "memory_slab_bytes"),
            ("Dirty", "memory_dirty_bytes"),
            ("SwapTotal", "swap_total_bytes"),
            ("SwapFree", "swap_free_bytes"),
        ] {
            metric(&mut snapshot.metrics, name, mem.get(field).map(|n| *n as f64));
        }
        let total = mem.get("MemTotal").copied().unwrap_or(0);
        let used = mem
            .get("MemAvailable")
            .and_then(|available| total.checked_sub(*available));
        metric(&mut snapshot.metrics, "memory_used_bytes", used.map(|v| v as f64));
        metric(
            &mut snapshot.metrics,
            "memory_used_percent",
            used.filter(|_| total > 0)
                .map(|v| v as f64 / total as f64 * 100.0),
        );
        metric(
            &mut snapshot.metrics,
            "swap_used_bytes",
            mem.get("SwapTotal")
                .zip(mem.get("SwapFree"))
                .and_then(|(t, f)| t.checked_sub(*f))
                .map(|v| v as f64),
        );
        if let Ok(load) = fs::read_to_string(self.proc.join("loadavg")) {
            for (index, field) in ["load_1m", "load_5m", "load_15m"].iter().enumerate() {
                metric(
                    &mut snapshot.metrics,
                    field,
                    load.split_whitespace()
                        .nth(index)
                        .and_then(|v| v.parse::<f64>().ok()),
                );
            }
        }
        let uptime = fs::read_to_string(self.proc.join("uptime"))
            .ok()
            .and_then(|s| s.split_whitespace().next()?.parse::<f64>().ok());
        metric(&mut snapshot.metrics, "uptime_seconds", uptime);
        let host_counters = numbers(&stat);
        for (key, name) in [
            ("ctxt", "context_switches_per_second"),
            ("intr", "interrupts_per_second"),
            ("processes", "forks_per_second"),
        ] {
            let rate = self.rate(format!("host:{key}"), host_counters.get(key).copied(), at);
            metric(&mut snapshot.metrics, name, rate);
        }
        for (key, name) in
            [("procs_running", "runnable_processes"), ("procs_blocked", "blocked_processes")]
        {
            metric(&mut snapshot.metrics, name, host_counters.get(key).map(|v| *v as f64));
        }
        if let Some(vm) = read_numbers(self.proc.join("vmstat")) {
            for key in ["pgmajfault", "pswpin", "pswpout", "oom_kill"] {
                metric(
                    &mut snapshot.metrics,
                    &format!("{key}_total"),
                    vm.get(key).map(|v| *v as f64),
                );
                let rate = self.rate(format!("host:{key}"), vm.get(key).copied(), at);
                metric(&mut snapshot.metrics, &format!("{key}_per_second"), rate);
            }
        }
        pressure(&self.proc.join("pressure"), &mut snapshot.metrics);
        self.processes(&mut snapshot, at, uptime.unwrap_or(0.0))?;
        self.devices(&mut snapshot, at);
        snapshot.filesystems = filesystems(&self.proc, &mut snapshot.warnings);
        snapshot.sample_duration_ms = at.elapsed().as_millis().min(u64::MAX as u128) as u64;
        self.previous = std::mem::take(&mut self.current_counters);
        Ok(snapshot)
    }

    fn processes(&mut self, snapshot: &mut Snapshot, at: Instant, uptime: f64) -> Result<()> {
        let mut raw = BTreeMap::new();
        let mut selected = BTreeMap::<u32, String>::new();
        for dir in fs::read_dir(&self.proc)? {
            let Ok(dir) = dir else { continue };
            let Some(pid) = dir.file_name().to_str().and_then(|s| s.parse::<u32>().ok()) else {
                continue;
            };
            let path = dir.path();
            let Some(stat) = fs::read_to_string(path.join("stat"))
                .ok()
                .as_deref()
                .and_then(parse_stat)
            else {
                continue;
            };
            let name = process_name(&path, &stat);
            let cgroup = fs::read_to_string(path.join("cgroup")).ok().and_then(|s| {
                s.lines()
                    .find_map(|line| line.strip_prefix("0::").map(str::to_owned))
            });
            let unit = cgroup.as_deref().and_then(service_unit);
            if is_monitored_process(&name) || self.extras.contains(&name) || unit.is_some() {
                selected.insert(pid, unit.unwrap_or_else(|| name.clone()));
            }
            raw.insert(pid, (stat, name, cgroup));
        }
        // Follow the whole process tree (browser helpers and agent workers too).
        loop {
            let children: Vec<_> = raw
                .iter()
                .filter_map(|(pid, (stat, _, _))| {
                    (!selected.contains_key(pid))
                        .then(|| selected.get(&stat.ppid).map(|s| (*pid, s.clone())))
                        .flatten()
                })
                .collect();
            if children.is_empty() {
                break;
            }
            selected.extend(children);
        }
        metric(&mut snapshot.metrics, "host_process_count", raw.len() as f64);
        let mut cgroups = BTreeSet::new();
        let mut identities = BTreeSet::new();
        for (pid, service) in selected {
            let Some((stat, name, cgroup)) = raw.get(&pid) else { continue };
            let path = self.proc.join(pid.to_string());
            let id = format!("{}:{pid}:{}", snapshot.boot_id, stat.start);
            let mut metrics = Metrics::new();
            let cpu = self
                .rate(format!("{id}:cpu"), Some(stat.ticks), at)
                .map(|v| v / self.ticks_per_second * 100.0);
            metric(&mut metrics, "cpu_percent", cpu);
            metric(
                &mut metrics,
                "cpu_host_percent",
                cpu.filter(|_| snapshot.cpu_count > 0)
                    .map(|v| v / snapshot.cpu_count as f64),
            );
            metric(
                &mut metrics,
                "rss_bytes",
                stat.rss_pages.saturating_mul(self.page_bytes) as f64,
            );
            metric(&mut metrics, "virtual_bytes", stat.virtual_bytes as f64);
            metric(&mut metrics, "threads", stat.threads as f64);
            metric(
                &mut metrics,
                "age_seconds",
                (uptime - stat.start as f64 / self.ticks_per_second).max(0.0),
            );
            for (label, count) in
                [("minor_faults_per_second", stat.minor), ("major_faults_per_second", stat.major)]
            {
                let rate = self.rate(format!("{id}:{label}"), Some(count), at);
                metric(&mut metrics, label, rate);
            }
            if let Some(status) = read_numbers(path.join("status")) {
                for (key, label) in [
                    ("VmRSS", "rss_bytes"),
                    ("VmHWM", "rss_peak_bytes"),
                    ("RssAnon", "rss_anon_bytes"),
                    ("RssFile", "rss_file_bytes"),
                    ("VmSwap", "swap_bytes"),
                ] {
                    metric(&mut metrics, label, status.get(key).map(|v| *v as f64));
                }
                for key in ["voluntary_ctxt_switches", "nonvoluntary_ctxt_switches"] {
                    let rate = self.rate(format!("{id}:{key}"), status.get(key).copied(), at);
                    metric(&mut metrics, &format!("{key}_per_second"), rate);
                }
            }
            metric(
                &mut metrics,
                "open_fds",
                fs::read_dir(path.join("fd"))
                    .ok()
                    .map(|dir| dir.filter_map(Result::ok).count() as f64),
            );
            let io = read_numbers(path.join("io"));
            for key in ["read_bytes", "write_bytes", "rchar", "wchar"] {
                let value = io.as_ref().and_then(|io| io.get(key).copied());
                let rate = self.rate(format!("{id}:{key}"), value, at);
                metric(&mut metrics, &format!("{key}_per_second"), rate);
            }
            if !self.pss_interval.is_zero() {
                if self
                    .pss
                    .get(&id)
                    .is_none_or(|(last, _, _)| at.duration_since(*last) >= self.pss_interval)
                {
                    if let Some(rollup) = read_numbers(path.join("smaps_rollup")) {
                        self.pss
                            .insert(id.clone(), (at, rollup, snapshot.sampled_at_ms));
                    }
                }
                let rollup = self.pss.get(&id);
                metric(
                    &mut metrics,
                    "pss_bytes",
                    rollup.and_then(|(_, v, _)| v.get("Pss").map(|n| *n as f64)),
                );
                metric(
                    &mut metrics,
                    "uss_bytes",
                    rollup.map(|(_, v, _)| {
                        v.get("Private_Clean")
                            .copied()
                            .unwrap_or(0)
                            .saturating_add(v.get("Private_Dirty").copied().unwrap_or(0))
                            as f64
                    }),
                );
                metric(&mut metrics, "pss_sampled_at_ms", rollup.map(|(_, _, ts)| *ts as f64));
            }
            // Do not publish a mixture of two incarnations after PID reuse.
            if fs::read_to_string(path.join("stat"))
                .ok()
                .as_deref()
                .and_then(parse_stat)
                .is_none_or(|end| end.start != stat.start)
            {
                continue;
            }
            identities.insert(id.clone());
            if let Some(cgroup) = cgroup.as_ref().filter(|v| v.as_str() != "/") {
                cgroups.insert(cgroup.clone());
            }
            snapshot.processes.push(Process {
                id,
                pid: stat.pid,
                ppid: stat.ppid,
                name: name.clone(),
                service,
                state: stat.state.clone(),
                cgroup: cgroup.clone(),
                started_at_ms: snapshot.sampled_at_ms
                    - ((uptime - stat.start as f64 / self.ticks_per_second).max(0.0) * 1000.0)
                        as i64,
                metrics,
            });
        }
        for proc in &snapshot.processes {
            if !self.previous_processes.contains_key(&proc.id) {
                snapshot.events.push(process_event(
                    snapshot.sampled_at_ms,
                    if self.initialized { "appeared" } else { "observed" },
                    proc,
                ));
            }
        }
        for (id, proc) in &self.previous_processes {
            if !identities.contains(id) {
                snapshot
                    .events
                    .push(process_event(snapshot.sampled_at_ms, "disappeared", proc));
            }
        }
        self.previous_processes = snapshot
            .processes
            .iter()
            .map(|p| (p.id.clone(), p.clone()))
            .collect();
        self.pss.retain(|id, _| identities.contains(id));
        self.initialized = true;
        metric(&mut snapshot.metrics, "monitored_process_count", snapshot.processes.len() as f64);
        for key in [
            "rss_bytes",
            "cpu_percent",
            "threads",
            "read_bytes_per_second",
            "write_bytes_per_second",
        ] {
            let values: Option<Vec<_>> = snapshot
                .processes
                .iter()
                .map(|p| p.metrics.get(key).copied().flatten())
                .collect();
            metric(
                &mut snapshot.metrics,
                &format!("monitored_{key}"),
                values.map(|v| v.iter().sum::<f64>()),
            );
        }
        for (family, prefix) in [
            ("llm_access", "llm_access"),
            ("juicefs", "juicefs"),
            ("http_client_cli", "http_client_cli"),
        ] {
            let members: Vec<_> = snapshot
                .processes
                .iter()
                .filter(|process| service_family(&process.service, &process.name) == Some(family))
                .collect();
            metric(&mut snapshot.metrics, &format!("{prefix}_process_count"), members.len() as f64);
            for key in [
                "cpu_percent",
                "cpu_host_percent",
                "rss_bytes",
                "pss_bytes",
                "uss_bytes",
                "threads",
                "read_bytes_per_second",
                "write_bytes_per_second",
            ] {
                let values: Option<Vec<f64>> = (!members.is_empty())
                    .then(|| {
                        members
                            .iter()
                            .map(|process| process.metrics.get(key).copied().flatten())
                            .collect::<Option<Vec<f64>>>()
                    })
                    .flatten();
                metric(
                    &mut snapshot.metrics,
                    &format!("{prefix}_{key}"),
                    values.map(|v| v.iter().sum::<f64>()),
                );
            }
        }
        for name in cgroups {
            if let Some(path) = safe_cgroup(&self.sys.join("fs/cgroup"), &name) {
                snapshot.cgroups.push(self.cgroup(&path, &name, at));
            }
        }
        Ok(())
    }

    fn cgroup(&mut self, path: &Path, name: &str, at: Instant) -> Entity {
        let mut metrics = Metrics::new();
        for file in [
            "memory.current",
            "memory.max",
            "memory.high",
            "memory.swap.current",
            "memory.swap.max",
            "pids.current",
            "pids.max",
        ] {
            metric(
                &mut metrics,
                file,
                fs::read_to_string(path.join(file))
                    .ok()
                    .and_then(|v| v.trim().parse::<f64>().ok()),
            );
        }
        if let Some(events) = read_numbers(path.join("memory.events")) {
            for (key, value) in events {
                metric(&mut metrics, &format!("memory.events.{key}"), value as f64);
            }
        }
        if let Some(cpu) = read_numbers(path.join("cpu.stat")) {
            for (key, divisor) in [("usage_usec", 10_000.0), ("throttled_usec", 10_000.0)] {
                let rate = self
                    .rate(format!("cgroup:{name}:{key}"), cpu.get(key).copied(), at)
                    .map(|v| v / divisor);
                metric(
                    &mut metrics,
                    if key == "usage_usec" { "cpu_percent" } else { "cpu_throttled_percent" },
                    rate,
                );
            }
            metric(
                &mut metrics,
                "cpu_throttled_periods_total",
                cpu.get("nr_throttled").map(|v| *v as f64),
            );
        }
        if let Ok(limit) = fs::read_to_string(path.join("cpu.max")) {
            let mut fields = limit.split_whitespace();
            let quota = fields.next().and_then(|v| v.parse::<f64>().ok());
            let period = fields
                .next()
                .and_then(|v| v.parse::<f64>().ok())
                .filter(|v| *v > 0.0);
            metric(&mut metrics, "cpu_quota_cores", quota.zip(period).map(|(q, p)| q / p));
        }
        pressure(path, &mut metrics);
        Entity {
            id: name.to_owned(),
            label: name.to_owned(),
            metrics,
        }
    }

    fn devices(&mut self, snapshot: &mut Snapshot, at: Instant) {
        if let Ok(net) = fs::read_to_string(self.proc.join("net/dev")) {
            let mut external_rx_bytes = 0_u64;
            let mut external_tx_bytes = 0_u64;
            let mut has_external_interface = false;
            for line in net.lines().skip(2) {
                let Some((name, data)) = line.split_once(':') else { continue };
                let name = name.trim();
                let values: Vec<u64> = data
                    .split_whitespace()
                    .filter_map(|v| v.parse().ok())
                    .collect();
                if values.len() < 16 {
                    continue;
                }
                let mut metrics = Metrics::new();
                if is_external_network_interface(name) {
                    has_external_interface = true;
                    external_rx_bytes = external_rx_bytes.saturating_add(values[0]);
                    external_tx_bytes = external_tx_bytes.saturating_add(values[8]);
                }
                for (i, key) in [
                    (0, "rx_bytes"),
                    (1, "rx_packets"),
                    (2, "rx_errors"),
                    (3, "rx_drops"),
                    (8, "tx_bytes"),
                    (9, "tx_packets"),
                    (10, "tx_errors"),
                    (11, "tx_drops"),
                ] {
                    metric(&mut metrics, &format!("{key}_total"), values[i] as f64);
                    let rate = self.rate(format!("net:{name}:{key}"), Some(values[i]), at);
                    metric(&mut metrics, &format!("{key}_per_second"), rate);
                }
                snapshot.networks.push(Entity {
                    id: name.into(),
                    label: name.into(),
                    metrics,
                });
            }
            metric(
                &mut snapshot.metrics,
                "network_external_rx_bytes_per_second",
                self.rate(
                    "net:external:rx_bytes".into(),
                    has_external_interface.then_some(external_rx_bytes),
                    at,
                ),
            );
            metric(
                &mut snapshot.metrics,
                "network_external_tx_bytes_per_second",
                self.rate(
                    "net:external:tx_bytes".into(),
                    has_external_interface.then_some(external_tx_bytes),
                    at,
                ),
            );
        }
        if let Ok(disks) = fs::read_to_string(self.proc.join("diskstats")) {
            for line in disks.lines() {
                let fields: Vec<_> = line.split_whitespace().collect();
                if fields.len() < 14 {
                    continue;
                }
                let name = fields[2];
                // Whole block devices only; partitions would count the same IO twice.
                if !self.sys.join("block").join(name).exists()
                    || name.starts_with("loop")
                    || name.starts_with("ram")
                {
                    continue;
                }
                let get = |index: usize| fields.get(index).and_then(|v| v.parse::<u64>().ok());
                let mut metrics = Metrics::new();
                for (i, key, factor) in [
                    (3, "reads_per_second", 1.0),
                    (5, "read_bytes_per_second", 512.0),
                    (7, "writes_per_second", 1.0),
                    (9, "write_bytes_per_second", 512.0),
                    (12, "busy_percent", 0.1),
                    (13, "queue_depth", 0.001),
                ] {
                    let rate = self
                        .rate(format!("disk:{name}:{key}"), get(i), at)
                        .map(|v| v * factor);
                    metric(&mut metrics, key, rate);
                }
                metric(&mut metrics, "in_flight", get(11).map(|v| v as f64));
                snapshot.disks.push(Entity {
                    id: name.into(),
                    label: name.into(),
                    metrics,
                });
            }
        }
    }
}

fn process_event(ts: i64, kind: &str, p: &Process) -> Event {
    Event {
        sampled_at_ms: ts,
        kind: kind.to_owned(),
        process_id: p.id.clone(),
        pid: p.pid,
        name: p.name.clone(),
        service: p.service.clone(),
    }
}

fn cpu_metrics(previous: Option<&[u64]>, current: &[u64]) -> Metrics {
    let mut result = Metrics::new();
    let deltas = previous.filter(|p| p.len() == current.len()).and_then(|p| {
        current
            .iter()
            .zip(p)
            .map(|(a, b)| a.checked_sub(*b))
            .collect::<Option<Vec<_>>>()
    });
    let total = deltas
        .as_ref()
        .map(|d| d.iter().sum::<u64>())
        .filter(|total| *total > 0);
    for (name, index) in [
        ("cpu_user_percent", 0),
        ("cpu_system_percent", 2),
        ("cpu_iowait_percent", 4),
        ("cpu_steal_percent", 7),
    ] {
        metric(
            &mut result,
            name,
            deltas
                .as_ref()
                .zip(total)
                .and_then(|(d, t)| d.get(index).map(|v| *v as f64 / t as f64 * 100.0)),
        );
    }
    metric(
        &mut result,
        "cpu_percent",
        deltas.as_ref().zip(total).and_then(|(d, t)| {
            Some((t.checked_sub(*d.get(3)?)?.checked_sub(*d.get(4)?)?) as f64 / t as f64 * 100.0)
        }),
    );
    result
}

fn pressure(root: &Path, metrics: &mut Metrics) {
    for resource in ["cpu", "memory", "io"] {
        let filename = if root.ends_with("pressure") {
            resource.to_owned()
        } else {
            format!("{resource}.pressure")
        };
        if let Ok(content) = fs::read_to_string(root.join(filename)) {
            for line in content.lines() {
                let mut fields = line.split_whitespace();
                let kind = fields.next().unwrap_or_default();
                for field in fields {
                    if let Some((name, value)) = field.split_once('=') {
                        metric(
                            metrics,
                            &format!("psi_{resource}_{kind}_{name}"),
                            value.parse::<f64>().ok(),
                        );
                    }
                }
            }
        }
    }
}

fn mount_unescape(value: &str) -> String {
    value
        .replace("\\040", " ")
        .replace("\\011", "\t")
        .replace("\\012", "\n")
        .replace("\\134", "\\")
}

fn filesystems(proc: &Path, warnings: &mut Vec<String>) -> Vec<Entity> {
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    let Ok(mounts) = fs::read_to_string(proc.join("self/mountinfo")) else { return out };
    for line in mounts.lines() {
        let Some((left, right)) = line.split_once(" - ") else { continue };
        let fields: Vec<_> = left.split_whitespace().collect();
        let kind = right.split_whitespace().next().unwrap_or_default();
        // Avoid statvfs calls into unavailable network/FUSE filesystems.
        if fields.len() < 6
            || !matches!(kind, "ext4" | "ext3" | "xfs" | "btrfs" | "overlay" | "tmpfs")
            || !seen.insert(fields[2].to_owned())
        {
            continue;
        }
        let mount = mount_unescape(fields[4]);
        let Ok(cpath) = std::ffi::CString::new(mount.as_bytes()) else { continue };
        let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
        // SAFETY: cpath is NUL terminated; stat points to writable statvfs storage.
        let status = unsafe { libc::statvfs(cpath.as_ptr(), stat.as_mut_ptr()) };
        if status != 0 {
            warnings.push(format!("filesystem unavailable: {mount}"));
            continue;
        }
        // SAFETY: successful statvfs initialized the struct.
        let stat = unsafe { stat.assume_init() };
        let mut metrics = Metrics::new();
        metric(&mut metrics, "total_bytes", stat.f_blocks as f64 * stat.f_frsize as f64);
        metric(&mut metrics, "available_bytes", stat.f_bavail as f64 * stat.f_frsize as f64);
        metric(
            &mut metrics,
            "used_bytes",
            stat.f_blocks.saturating_sub(stat.f_bfree) as f64 * stat.f_frsize as f64,
        );
        metric(&mut metrics, "inodes_total", stat.f_files as f64);
        metric(&mut metrics, "inodes_free", stat.f_ffree as f64);
        out.push(Entity {
            id: mount.clone(),
            label: format!("{mount} ({kind})"),
            metrics,
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stat_names_can_contain_spaces_and_parentheses() {
        let line = "123 (worker (job)) S 12 0 0 0 0 0 10 0 2 0 20 30 0 0 0 0 4 0 999 1024 7";
        let p = parse_stat(line).expect("stat");
        assert_eq!(
            (p.pid, p.ppid, p.start, p.ticks, p.rss_pages, p.threads),
            (123, 12, 999, 50, 7, 4)
        );
        assert_eq!(p.name, "worker (job)");
        assert!(parse_stat("123 broken").is_none());
    }

    #[test]
    fn cpu_rates_exclude_iowait_and_do_not_double_count_guests() {
        let p = [100, 0, 50, 800, 20, 0, 0, 30];
        let c = [130, 0, 60, 840, 30, 0, 0, 40];
        let m = cpu_metrics(Some(&p), &c);
        assert_eq!(m["cpu_percent"], Some(50.0));
        assert_eq!(m["cpu_iowait_percent"], Some(10.0));
        assert_eq!(m["cpu_steal_percent"], Some(10.0));
        assert_eq!(cpu_metrics(None, &c)["cpu_percent"], None);
        assert_eq!(cpu_metrics(Some(&c), &p)["cpu_percent"], None);
    }

    #[test]
    fn cgroup_path_cannot_escape_host_root() {
        let root = Path::new("/sys/fs/cgroup");
        assert!(safe_cgroup(root, "/../../etc").is_none());
        assert_eq!(
            safe_cgroup(root, "/system.slice/llm-access.service"),
            Some(root.join("system.slice/llm-access.service"))
        );
        assert_eq!(numbers("Pss: 12 kB\nwrite_bytes: 4096\n")["Pss"], 12288);
    }

    #[test]
    fn monitored_service_families_include_both_juicefs_mounts() {
        assert_eq!(
            service_unit("/system.slice/juicefs-llm-access.service"),
            Some("juicefs-llm-access.service".to_owned())
        );
        assert_eq!(
            service_unit("/system.slice/juicefs-llm-access-usage.service"),
            Some("juicefs-llm-access-usage.service".to_owned())
        );
        assert_eq!(service_family("llm-access.service", "llm-access"), Some("llm_access"));
        assert_eq!(service_family("juicefs-llm-access-usage.service", "juicefs"), Some("juicefs"));
        assert_eq!(service_family("llm-access-monitor.service", "llm-access-monitor"), None);
        assert_eq!(
            service_family("http-client-cli@proxy.service", "http-client-cli"),
            Some("http_client_cli")
        );
        assert!(is_http_cli_process("http-proxy-cli"));
        assert!(is_monitored_process("http-proxy-cli"));
        assert_eq!(
            service_unit("/system.slice/http-client-cli@proxy.service"),
            Some("http-client-cli@proxy.service".to_owned())
        );
        assert_eq!(
            service_unit("/system.slice/http-proxy-cli-aws-sg.service"),
            Some("http-proxy-cli-aws-sg.service".to_owned())
        );
    }

    #[test]
    fn external_network_totals_ignore_machine_internal_interfaces() {
        assert!(!is_external_network_interface("lo"));
        assert!(!is_external_network_interface("docker0"));
        assert!(!is_external_network_interface("veth1234"));
        assert!(!is_external_network_interface("br-abcdef"));
        assert!(!is_external_network_interface("bridge0"));
        assert!(is_external_network_interface("eth0"));
    }

    #[test]
    fn first_samples_counter_resets_and_pid_reuse_have_no_fabricated_rate() {
        // Counter arithmetic needs no live procfs or kernel accounting units.
        let mut c = Collector::default();
        let at = Instant::now();
        assert_eq!(c.rate("boot:pid:start1".into(), Some(100), at), None);
        c.previous = std::mem::take(&mut c.current_counters);
        assert_eq!(
            c.rate("boot:pid:start1".into(), Some(300), at + Duration::from_secs(2)),
            Some(100.0)
        );
        assert_eq!(c.rate("boot:pid:start2".into(), Some(300), at + Duration::from_secs(2)), None);
        assert_eq!(c.rate("boot:pid:start1".into(), Some(90), at + Duration::from_secs(2)), None);
    }
}
