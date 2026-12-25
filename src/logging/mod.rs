use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Mutex;

use flate2::Compression;
use flate2::write::GzEncoder;
use thiserror::Error;
use time::{OffsetDateTime, UtcOffset};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::filter::{EnvFilter, LevelFilter};
use tracing_subscriber::fmt::time::OffsetTime;
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{Layer, fmt};

use crate::config::LoggingConfig;

const MAX_ARCHIVE_SUFFIX: u32 = 1000;

#[derive(Debug, Error)]
pub enum LoggingError {
    #[error("I/O error initializing logger: {0}")]
    Io(#[from] io::Error),
    #[error("could not allocate unique archive filename after {MAX_ARCHIVE_SUFFIX} attempts")]
    ArchiveNameExhausted,
    #[error("tracing subscriber already initialized")]
    AlreadyInitialized,
}

struct RollingFileState {
    current_day: u8,
    file: Option<BufWriter<File>>,
}

pub struct GzipRollingFileLayer {
    log_dir: PathBuf,
    latest_filename: String,
    compress_archived: bool,
    min_level: LevelFilter,
    state: Mutex<RollingFileState>,
}

impl GzipRollingFileLayer {
    pub fn new(config: &LoggingConfig, min_level: LevelFilter) -> Result<Self, LoggingError> {
        let log_dir = PathBuf::from(&config.directory);
        fs::create_dir_all(&log_dir)?;

        let latest_path = log_dir.join(&config.file);
        if latest_path.exists() {
            archive_existing_file(&log_dir, &latest_path, config.compress_archived)?;
        }

        let file = BufWriter::new(File::create(&latest_path)?);
        let now = OffsetDateTime::now_local().unwrap_or_else(|_| OffsetDateTime::now_utc());

        Ok(Self {
            log_dir,
            latest_filename: config.file.clone(),
            compress_archived: config.compress_archived,
            min_level,
            state: Mutex::new(RollingFileState {
                current_day: now.day(),
                file: Some(file),
            }),
        })
    }

    fn should_log(&self, level: Level) -> bool {
        match level {
            Level::ERROR => self.min_level >= LevelFilter::ERROR,
            Level::WARN => self.min_level >= LevelFilter::WARN,
            Level::INFO => self.min_level >= LevelFilter::INFO,
            Level::DEBUG => self.min_level >= LevelFilter::DEBUG,
            Level::TRACE => self.min_level >= LevelFilter::TRACE,
        }
    }

    fn rotate_locked(
        &self,
        state: &mut RollingFileState,
        now: OffsetDateTime,
    ) -> Result<(), LoggingError> {
        if let Some(mut writer) = state.file.take() {
            writer.flush()?;
        }

        let latest_path = self.log_dir.join(&self.latest_filename);
        if latest_path.exists() {
            archive_existing_file(&self.log_dir, &latest_path, self.compress_archived)?;
        }

        state.file = Some(BufWriter::new(File::create(&latest_path)?));
        state.current_day = now.day();
        Ok(())
    }
}

impl<S> Layer<S> for GzipRollingFileLayer
where
    S: Subscriber,
{
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let metadata = event.metadata();
        let level = *metadata.level();
        if !self.should_log(level) {
            return;
        }

        let now = OffsetDateTime::now_local().unwrap_or_else(|_| OffsetDateTime::now_utc());
        let mut visitor = MessageVisitor::default();
        event.record(&mut visitor);
        let clean_msg = sanitize_log_message(&visitor.message);
        let target = metadata.target();

        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        if guard.current_day != now.day() {
            let _ = self.rotate_locked(&mut guard, now);
        }

        if let Some(writer) = guard.file.as_mut() {
            let _ = writeln!(
                writer,
                "[{:04}-{:02}-{:02} {:02}:{:02}:{:02}] [{level}] [{target}] {clean_msg}",
                now.year(),
                u8::from(now.month()),
                now.day(),
                now.hour(),
                now.minute(),
                now.second()
            );
            let _ = writer.flush();
        }
    }
}

#[derive(Default)]
struct MessageVisitor {
    message: String,
}

impl tracing::field::Visit for MessageVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            let formatted = format!("{value:?}");
            self.message = formatted
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .map_or_else(|| formatted.clone(), ToOwned::to_owned);
        }
    }
}

#[must_use]
pub fn sanitize_log_message(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars();

    while let Some(ch) = chars.next() {
        if ch == '\x1b' {
            for seq in chars.by_ref() {
                if seq.is_ascii_alphabetic() {
                    break;
                }
            }
        } else if ch.is_control() {
            out.push(' ');
        } else {
            out.push(ch);
        }
    }
    out
}

fn archive_existing_file(
    log_dir: &Path,
    latest_path: &Path,
    compress: bool,
) -> Result<PathBuf, LoggingError> {
    let ts = fs::metadata(latest_path)
        .and_then(|m| m.modified())
        .map_or_else(|_| OffsetDateTime::now_utc(), OffsetDateTime::from);

    let base_name = format!(
        "{:04}-{:02}-{:02}_{:02}-{:02}-{:02}",
        ts.year(),
        u8::from(ts.month()),
        ts.day(),
        ts.hour(),
        ts.minute(),
        ts.second()
    );
    let ext = if compress { "log.gz" } else { "log" };

    let archive_path = find_unique_archive_path(log_dir, &base_name, ext)?;
    if compress {
        let mut src = File::open(latest_path)?;
        let dst = File::create(&archive_path)?;
        let mut encoder = GzEncoder::new(BufWriter::new(dst), Compression::best());
        io::copy(&mut src, &mut encoder)?;
        encoder.finish()?;
        fs::remove_file(latest_path)?;
    } else {
        fs::rename(latest_path, &archive_path)?;
    }
    Ok(archive_path)
}

fn find_unique_archive_path(
    log_dir: &Path,
    base_name: &str,
    ext: &str,
) -> Result<PathBuf, LoggingError> {
    let first = log_dir.join(format!("{base_name}.{ext}"));
    if !first.exists() {
        return Ok(first);
    }

    for idx in 1..=MAX_ARCHIVE_SUFFIX {
        let candidate = log_dir.join(format!("{base_name}-{idx}.{ext}"));
        if !candidate.exists() {
            return Ok(candidate);
        }
    }
    Err(LoggingError::ArchiveNameExhausted)
}

pub fn init_logger(config: &LoggingConfig) -> Result<(), LoggingError> {
    if !config.enabled {
        return Ok(());
    }

    let level = std::env::var("RUST_LOG")
        .ok()
        .as_deref()
        .or(Some(config.level.as_str()))
        .and_then(|s| LevelFilter::from_str(s).ok())
        .unwrap_or(LevelFilter::INFO);

    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(level.to_string().to_ascii_lowercase()));

    let file_layer = if config.file.trim().is_empty() {
        None
    } else {
        Some(GzipRollingFileLayer::new(config, level)?)
    };

    let fmt_layer = fmt::layer()
        .with_ansi(config.display.color)
        .with_target(config.fields.target)
        .with_thread_names(config.fields.threads)
        .with_thread_ids(config.fields.thread_ids);

    let init_res = if config.display.timestamp {
        let offset = UtcOffset::current_local_offset().unwrap_or(UtcOffset::UTC);
        let parsed_fmt = time::format_description::parse_owned::<2>(&config.timestamp_format)
            .unwrap_or_else(|_| {
                time::macros::format_description!("[hour]:[minute]:[second]")
                    .to_owned()
                    .into()
            });
        let layer_with_time = fmt_layer.with_timer(OffsetTime::new(offset, parsed_fmt));
        tracing_subscriber::registry()
            .with(env_filter)
            .with(layer_with_time)
            .with(file_layer)
            .try_init()
    } else {
        let layer_no_time = fmt_layer.without_time();
        tracing_subscriber::registry()
            .with(env_filter)
            .with(layer_no_time)
            .with(file_layer)
            .try_init()
    };

    init_res.map_err(|_| LoggingError::AlreadyInitialized)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitizes_ansi_and_control_characters() {
        assert_eq!(sanitize_log_message("\x1b[32mgreen\x1b[0m"), "green");
        assert_eq!(
            sanitize_log_message("line1\n[INFO] forged"),
            "line1 [INFO] forged"
        );
        assert_eq!(sanitize_log_message("a\r\nb"), "a  b");
    }

    #[test]
    fn rotates_existing_latest_log_to_gzip() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let latest = dir.path().join("latest.log");
        fs::write(&latest, "previous session log\n")?;

        let cfg = LoggingConfig {
            enabled: true,
            level: "info".to_owned(),
            display: crate::config::LogDisplayOptions {
                color: false,
                timestamp: true,
            },
            timestamp_format: "[hour]:[minute]:[second]".to_owned(),
            fields: crate::config::LogFieldOptions {
                target: true,
                threads: false,
                thread_ids: false,
            },
            directory: dir.path().display().to_string(),
            file: "latest.log".to_owned(),
            compress_archived: true,
        };

        let _layer = GzipRollingFileLayer::new(&cfg, LevelFilter::INFO)?;
        assert!(latest.exists());

        let gz_count = fs::read_dir(dir.path())?
            .filter_map(Result::ok)
            .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("gz"))
            .count();
        assert_eq!(gz_count, 1);
        Ok(())
    }
}
