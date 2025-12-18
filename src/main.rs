use std::{
    borrow::Cow,
    time::{Duration, SystemTime},
};

use procfs::Current;
use serde::Deserialize;
use simple_telemetry::{
    metrics::{self, NoLabels},
    OtlpConfig,
};
use thiserror::Error;

fn main() {
    let Ok(rt) = tokio::runtime::Runtime::new().map_err(abort_err);

    rt.block_on(run())
}

fn abort_err<E: std::error::Error>(err: E) -> ! {
    eprintln!("unrecoverable error: {:?}", err);
    std::process::exit(1)
}

async fn run() {
    let Ok(config) = Config::load().await.map_err(abort_err);
    let _logger = simple_telemetry::init_telemetry("system-metrics", config.otlp.clone());
    JournalMonitor::spawn(config).await;
    SystemdMetrics::spawn(config).await;
    let _ = tokio::signal::ctrl_c().await;
}

#[derive(Debug, Clone, Error)]
enum ConfigErr {
    #[error("unable to parse config")]
    ParseErr(#[from] toml::de::Error),
    #[error("unable to read config")]
    ReadErr,
}

#[derive(Clone, Deserialize)]
struct Config {
    otlp: OtlpConfig,
    metrics: MetricsConfig,
}

impl Config {
    async fn load() -> Result<&'static Config, ConfigErr> {
        let config_bytes = tokio::fs::read("config.toml")
            .await
            .map_err(|_| ConfigErr::ReadErr)?;
        let config_str = String::from_utf8_lossy(&config_bytes);
        let config = toml::from_str(&config_str)?;

        Ok(Box::leak(Box::new(config)))
    }
}

#[derive(Clone, Deserialize)]
struct MetricsConfig {
    #[serde(default)]
    allowlist: Vec<String>,
    #[serde(default)]
    denylist: Vec<String>,
}

#[derive(Debug, Clone, Error)]
enum SystemdMetricsErr {
    #[error("unable to connect to dbus")]
    DbusCreationFailed(#[from] zbus::Error),
    #[error("unable to open journal")]
    JournalOpeningFailed,
}

struct SystemdMetrics {
    config: &'static Config,
    connection: zbus::Connection,
}

impl SystemdMetrics {
    async fn spawn(config: &'static Config) {
        let _ = tokio::spawn(async {
            let systemd_metrics = SystemdMetrics::new(config).await?;
            systemd_metrics.monitor().await;

            Ok::<_, SystemdMetricsErr>(())
        });
    }

    async fn new(config: &'static Config) -> Result<Self, SystemdMetricsErr> {
        let connection = zbus::Connection::system().await?;

        Ok(Self { config, connection })
    }

    async fn monitor(&self) {
        let Ok(manager) = systemd_zbus::ManagerProxy::new(&self.connection)
            .await
            .map_err(abort_err);

        let use_allowlist = !self.config.metrics.allowlist.is_empty();
        let use_denylist = !self.config.metrics.allowlist.is_empty();
        let Ok(proc_mon) = ProcessMonitor::new().map_err(abort_err);

        loop {
            proc_mon.record();
            let units = manager.list_units().await;

            if let Ok(units) = units {
                for unit in units {
                    if use_allowlist && !self.config.metrics.allowlist.contains(&unit.name) {
                        continue;
                    }

                    if use_denylist && self.config.metrics.denylist.contains(&unit.name) {
                        continue;
                    }

                    unit.active.record(
                        "systemd_units.active_state",
                        [("unit_name", unit.name.clone())],
                    );

                    let Ok(processes) = manager.get_unit_processes(&unit.name).await else {
                        continue;
                    };

                    let stats = processes
                        .into_iter()
                        .fold(ProcessStats::default(), |acc, next| {
                            if let Ok(stats) = proc_mon.stats(next.pid as i32) {
                                ProcessStats {
                                    uptime_secs: acc.uptime_secs.max(stats.uptime_secs),
                                    kernel_time_secs: acc.kernel_time_secs + stats.kernel_time_secs,
                                    user_time_secs: acc.user_time_secs + stats.user_time_secs,
                                    resident_set_size_bytes: acc.resident_set_size_bytes
                                        + stats.resident_set_size_bytes,
                                    virtual_size_bytes: acc.virtual_size_bytes
                                        + stats.virtual_size_bytes,
                                }
                            } else {
                                acc
                            }
                        });

                    stats.record(&unit.name);
                }
            }

            tokio::time::sleep(std::time::Duration::from_secs(
                self.config.otlp.metrics_interval,
            ))
            .await;
        }
    }
}

struct ProcessMonitor {
    ticks_per_sec: u64,
    page_size_bytes: u64,
    boot_time: SystemTime,
}

impl ProcessMonitor {
    fn new() -> Result<Self, procfs::ProcError> {
        let ticks_per_sec = procfs::ticks_per_second();
        let page_size_bytes = procfs::page_size();
        let boot_time = procfs::boot_time_secs()?;

        let boot_time = SystemTime::UNIX_EPOCH + Duration::from_secs(boot_time);

        Ok(Self {
            ticks_per_sec,
            page_size_bytes,
            boot_time,
        })
    }

    fn stats(&self, pid: i32) -> Result<ProcessStats, procfs::ProcError> {
        let proc = procfs::process::Process::new(pid as i32)?;
        let stat = proc.stat()?;

        let kernel_time_secs = stat.stime as f64 / self.ticks_per_sec as f64;
        let user_time_secs = stat.utime as f64 / self.ticks_per_sec as f64;

        let resident_set_size_bytes = stat.rss * self.page_size_bytes;
        let virtual_size_bytes = stat.vsize;

        let start_time = self.boot_time + Duration::from_secs(stat.starttime);
        let uptime = start_time.elapsed().unwrap_or_default();
        let uptime_secs = uptime.as_secs();

        Ok(ProcessStats {
            uptime_secs,
            kernel_time_secs,
            user_time_secs,
            resident_set_size_bytes,
            virtual_size_bytes,
        })
    }

    fn record(&self) {
        let uptime_secs = self.boot_time.elapsed().unwrap_or_default().as_secs();
        metrics::gauge_u64("system.uptime_secs", NoLabels, uptime_secs);
        if let Ok(mem) = procfs::Meminfo::current() {
            metrics::gauge_u64("system.mem_cached", NoLabels, mem.cached);
            metrics::gauge_u64("system.mem_free", NoLabels, mem.mem_free);
            metrics::gauge_u64("system.mem_total", NoLabels, mem.mem_total);
        }
        if let Ok(load_avg) = procfs::LoadAverage::current() {
            metrics::gauge_f64("system.load_avg_1_min", NoLabels, load_avg.one as f64);
            metrics::gauge_f64("system.load_avg_5_min", NoLabels, load_avg.five as f64);
            metrics::gauge_f64("system.load_avg_15_min", NoLabels, load_avg.fifteen as f64);
        }
    }
}

#[derive(Debug, Copy, Clone, Default)]
struct ProcessStats {
    uptime_secs: u64,
    kernel_time_secs: f64,
    user_time_secs: f64,
    resident_set_size_bytes: u64,
    virtual_size_bytes: u64,
}

impl ProcessStats {
    fn record(&self, unit: &str) {
        let labels = [("unit_name", unit.to_string())];
        metrics::gauge_u64(
            "systemd_units.uptime_secs",
            labels.clone(),
            self.uptime_secs,
        );
        metrics::gauge_f64(
            "systemd_units.kernel_time_secs",
            labels.clone(),
            self.kernel_time_secs,
        );
        metrics::gauge_f64(
            "systemd_units.user_time_secs",
            labels.clone(),
            self.user_time_secs,
        );
        metrics::gauge_u64(
            "systemd_units.resident_set_size_bytes",
            labels.clone(),
            self.resident_set_size_bytes,
        );
        metrics::gauge_u64(
            "systemd_units.virtual_size_bytes",
            labels.clone(),
            self.virtual_size_bytes,
        );
    }
}

trait EnumGauge: PartialEq + Sized {
    fn variants() -> impl Iterator<Item = Self>;
    fn name(&self) -> &'static str;
    fn record<
        L: IntoIterator<Item = (K, V)> + Clone,
        K: Into<Cow<'static, str>>,
        V: Into<Cow<'static, str>>,
    >(
        &self,
        name: &str,
        labels: L,
    ) {
        for variant in Self::variants() {
            let labels = labels
                .clone()
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .chain(Some(("state".into(), variant.name().into())));
            let value = if self == &variant { 1 } else { 0 };
            metrics::gauge_u64(name, labels, value);
        }
    }
}

impl EnumGauge for systemd_zbus::ActiveState {
    fn variants() -> impl Iterator<Item = Self> {
        use systemd_zbus::ActiveState;

        [
            ActiveState::Active,
            ActiveState::Activating,
            ActiveState::Deactivating,
            ActiveState::Failed,
            ActiveState::Inactive,
            ActiveState::Maintenance,
            ActiveState::Reloading,
        ]
        .into_iter()
    }

    fn name(&self) -> &'static str {
        self.into()
    }
}

impl EnumGauge for systemd_zbus::LoadState {
    fn variants() -> impl Iterator<Item = Self> {
        use systemd_zbus::LoadState;

        [
            LoadState::BadSetting,
            LoadState::Error,
            LoadState::Loaded,
            LoadState::Masked,
            LoadState::Merged,
            LoadState::NotFound,
            LoadState::Stub,
        ]
        .into_iter()
    }

    fn name(&self) -> &'static str {
        self.into()
    }
}

struct JournalMonitor {
    config: &'static Config,
    journal: journal::Journal,
}

impl JournalMonitor {
    async fn spawn(config: &'static Config) {
        tokio::task::spawn(async {
            let journal = JournalMonitor::new(config).await?;
            journal.monitor().await;

            Ok::<_, SystemdMetricsErr>(())
        });
    }

    async fn new(config: &'static Config) -> Result<Self, SystemdMetricsErr> {
        let journal = journal::Journal::new().await?;

        Ok(Self { journal, config })
    }

    async fn monitor(mut self) {
        loop {
            let Ok(entry) = self.journal.next_entry().await else {
                break;
            };

            use simple_telemetry::Level;

            let level = match entry.priority {
                0..=3 => Level::ERROR,
                4 => Level::WARN,
                5..=6 => Level::INFO,
                7 => Level::DEBUG,
                _ => Level::INFO,
            };

            let labels = entry
                .systemd_unit
                .map(|u| ("unit.name", u))
                .into_iter()
                .chain(entry.executable.map(|e| ("executable", e)));

            simple_telemetry::logs::log(entry.timestamp, level, entry.message, labels);
        }
    }
}

mod journal {

    use std::time::SystemTime;

    use super::SystemdMetricsErr;
    use tokio::{
        io::{AsyncReadExt, BufReader},
        process::{Child, ChildStdout},
    };

    pub(crate) struct Journal {
        #[allow(dead_code)]
        journal: Child,
        reader: JournalReader<ChildStdout>,
    }

    impl Journal {
        pub async fn new() -> Result<Self, SystemdMetricsErr> {
            let mut journal = tokio::process::Command::new("journalctl")
                .args(["-o", "export", "-f"])
                .stdout(std::process::Stdio::piped())
                .stdin(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .map_err(|_| SystemdMetricsErr::JournalOpeningFailed)?;
            let stdout = journal.stdout.take().unwrap();
            let reader = JournalReader::new(stdout);

            Ok(Self { journal, reader })
        }

        pub async fn next_entry(&mut self) -> Result<JournalEntry, tokio::io::Error> {
            self.reader.read_entry().await
        }
    }

    struct JournalReader<R> {
        reader: BufReader<R>,
        buf: Vec<u8>,
    }

    impl<R: tokio::io::AsyncRead + std::marker::Unpin> JournalReader<R> {
        fn new(reader: R) -> Self {
            let reader = BufReader::new(reader);

            Self {
                reader,
                buf: Vec::new(),
            }
        }

        async fn read_field_name(&mut self) -> Result<Option<FieldName>, tokio::io::Error> {
            if self.buf.capacity() > 1024 * 1024 {
                self.buf = Vec::new();
            }
            self.buf.clear();
            let mut first = true;
            loop {
                let c = self.reader.read_u8().await?;
                match c {
                    b'=' => {
                        return Ok(Some(FieldName::Text(
                            String::from_utf8_lossy(&self.buf).to_string(),
                        )));
                    }
                    b'\n' => {
                        if first {
                            return Ok(None);
                        }
                        return Ok(Some(FieldName::Binary(
                            String::from_utf8_lossy(&self.buf).to_string(),
                        )));
                    }
                    _ => self.buf.push(c),
                }

                first = false;
            }
        }

        async fn read_field_value(&mut self, field: FieldName) -> Result<Field, tokio::io::Error> {
            if self.buf.capacity() > 1024 * 1024 {
                self.buf = Vec::new();
            }
            self.buf.clear();
            match field {
                FieldName::Text(name) => {
                    let mut c = self.reader.read_u8().await?;
                    while c != b'\n' {
                        self.buf.push(c);
                        c = self.reader.read_u8().await?;
                    }

                    Ok(Field::Text(
                        name,
                        String::from_utf8_lossy(&self.buf).to_string(),
                    ))
                }
                FieldName::Binary(name) => {
                    let len = self.reader.read_u64_le().await? as usize;
                    let mut data = vec![0; len];
                    self.reader.read_exact(&mut data).await?;
                    let _ = self.reader.read_u8().await?;

                    Ok(Field::Binary(name, data))
                }
            }
        }

        async fn read_entry(&mut self) -> Result<JournalEntry, tokio::io::Error> {
            let mut timestamp = None;
            let mut priority = 6;
            let mut message = String::new();
            let mut systemd_unit = None;
            let mut executable = None;

            while let Some(field_name) = self.read_field_name().await? {
                let field = self.read_field_value(field_name).await?;

                let name = match &field {
                    Field::Text(name, _) => name,
                    Field::Binary(name, _) => name,
                };

                let take_string_val = |field| match field {
                    Field::Text(_, value) => value,
                    Field::Binary(_, data) => String::from_utf8_lossy(&data).to_string(),
                };

                match name.as_str() {
                    "__REALTIME_TIMESTAMP" => {
                        let Ok(timestamp_micros) = take_string_val(field).parse::<u64>() else {
                            continue;
                        };

                        let dur = std::time::Duration::from_micros(timestamp_micros);
                        let Some(time) = std::time::SystemTime::UNIX_EPOCH.checked_add(dur) else {
                            continue;
                        };

                        timestamp = Some(time);
                    }
                    "PRIORITY" => {
                        let Ok(priority_num) = take_string_val(field).parse::<u8>() else {
                            continue;
                        };
                        priority = priority_num;
                    }
                    "MESSAGE" => {
                        message = take_string_val(field);
                    }
                    "_SYSTEMD_UNIT" => {
                        systemd_unit = Some(take_string_val(field));
                    }
                    "_EXE" => {
                        executable = Some(take_string_val(field));
                    }
                    _ => {}
                }
            }

            Ok(JournalEntry {
                timestamp,
                priority,
                message,
                systemd_unit,
                executable,
            })
        }
    }

    enum FieldName {
        Text(String),
        Binary(String),
    }

    enum Field {
        Text(String, String),
        Binary(String, Vec<u8>),
    }

    #[derive(Debug, Clone)]
    pub(crate) struct JournalEntry {
        pub timestamp: Option<SystemTime>,
        pub priority: u8,
        pub message: String,
        pub systemd_unit: Option<String>,
        pub executable: Option<String>,
    }
}
