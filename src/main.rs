use std::env;
use std::path::PathBuf;
use std::sync::{Arc};
use std::time::Duration;
use anyhow::{bail, Context};
use clap::{Parser, Subcommand};
use dashmap::DashMap;
use dav_server::{memls::MemLs, DavHandler};
#[cfg(unix)]
use futures_util::stream::StreamExt;
use tracing::{debug, info};
use tracing_subscriber::EnvFilter;
#[cfg(unix)]
use {signal_hook::consts::signal::*, signal_hook_tokio::Signals};

use cache::Cache;
use drive::*;
use vfs::QuarkDriveFileSystem;
use webdav::WebDavServer;

mod cache;
mod log_writer;
mod prefetch;
mod drive;
mod vfs;
mod webdav;
use tokio::time::interval;

#[derive(Parser, Debug)]
#[command(name = "quarkdrive-webdav", about, version, author)]
#[command(args_conflicts_with_subcommands = true)]
struct Opt {
    /// Listen host
    #[arg(long, env = "HOST", default_value = "0.0.0.0")]
    host: String,
    /// Listen port
    #[arg(short, env = "PORT", default_value = "8080")]
    port: u16,

    ///  drive client_secret
    #[arg(long, env = "QUARK_COOKIE")]
    quark_cookie: Option<String>,
    /// 夸克网盘 Cookie 文件路径
    #[arg(long, env = "QUARK_COOKIE_FILE")]
    quark_cookie_file: Option<PathBuf>,

    /// WebDAV authentication username
    #[arg(short = 'U', long, env = "WEBDAV_AUTH_USER")]
    auth_user: Option<String>,
    /// WebDAV authentication password
    #[arg(short = 'W', long, env = "WEBDAV_AUTH_PASSWORD")]
    auth_password: Option<String>,
    /// Automatically generate index.html
    #[arg(short = 'I', long)]
    auto_index: bool,
    /// Read/download buffer size in bytes, defaults to 10MB
    #[arg(short = 'S', long, default_value = "10485760")]
    read_buffer_size: usize,
    /// Upload buffer size in bytes, defaults to 16MB
    #[arg(long, default_value = "16777216")]
    upload_buffer_size: usize,
    /// Directory entries cache size
    #[arg(long, default_value = "1000")]
    cache_size: u64,
    /// Directory entries cache expiration time in seconds
    #[arg(long, default_value = "600")]
    cache_ttl: u64,
    /// 分块预取缓存的上限（MB）。未指定时按系统内存自动选择（<1 GiB 为 64 MB，否则 128 MB）。
    /// 见 prefetch.rs：播放器每隔十几秒换一条连接，缓存配合单飞去重让新连接能命中上一条
    /// 已经拉回（或在途）的块，实测把上游放大比从 1.91× 压到 1.41×。
    #[arg(long, env = "CHUNK_CACHE_MB")]
    chunk_cache_mb: Option<u64>,
    /// 预取分块大小（MB）；未指定时按系统内存自动选择（<1 GiB 为 8 MB，否则 16 MB）
    #[arg(long, env = "PREFETCH_CHUNK_MB")]
    prefetch_chunk_mb: Option<u64>,
    /// 预取窗口深度（同时预排的块数）；未指定时默认为 4
    #[arg(long, env = "PREFETCH_AHEAD")]
    prefetch_ahead: Option<usize>,
    /// 预取全局最大并发下载数；未指定时按系统内存自动选择（<1 GiB 为 ahead，否则 ahead*2）
    #[arg(long, env = "PREFETCH_MAX_DOWNLOADS")]
    prefetch_max_downloads: Option<usize>,
    /// Root directory path
    #[arg(long, env = "WEBDAV_ROOT", default_value = "/")]
    root: String,
    /// Delete file permanently instead of trashing it
    #[arg(long)]
    no_trash: bool,
    /// Enable read only mode
    #[arg(long)]
    read_only: bool,
    /// TLS certificate file path
    #[arg(long, env = "TLS_CERT")]
    tls_cert: Option<PathBuf>,
    /// TLS private key file path
    #[arg(long, env = "TLS_KEY")]
    tls_key: Option<PathBuf>,
    /// Prefix to be stripped off when handling request.
    #[arg(long, env = "WEBDAV_STRIP_PREFIX")]
    strip_prefix: Option<String>,
    /// Enable debug log
    #[arg(long)]
    debug: bool,
    /// 日志文件路径；指定后日志将输出到该文件，单文件最大 30MB，超出后自动覆盖旧日志
    #[arg(long, env = "LOG_FILE")]
    log_file: Option<PathBuf>,
    /// Disable self auto upgrade
    #[arg(long)]
    no_self_upgrade: bool,
    /// Skip uploading same size file
    #[arg(long)]
    skip_upload_same_size: bool,
    /// Prefer downloading using HTTP protocol
    #[arg(long)]
    prefer_http_download: bool,
    /// Enable 302 redirect when possible
    #[arg(long)]
    redirect: bool,

    #[command(subcommand)]
    subcommands: Option<Commands>,

    #[arg(long, env = "REFRESH_CACHE_SECS_INTERVAL", default_value = "300")]
    refresh_cache_secs_interval: u64,

    /// Max seconds to wait for upload completion before returning early to client.
    /// If upload is still in progress after this timeout, return success to avoid
    /// client timeout while upload continues in the background.
    /// Set to 0 to wait indefinitely. Defaults to 280 seconds.
    #[arg(long, env = "UPLOAD_WAIT_TIMEOUT", default_value = "280")]
    upload_wait_timeout: u64,

    /// 上传临时文件存放目录路径，默认使用 /tmp
    #[arg(long, env = "UPLOAD_TEMP_FILE_PATH", default_value = "/tmp")]
    upload_temp_file_path: PathBuf,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Scan QRCode
    #[command(subcommand)]
    Qr(QrCommand),
}

#[derive(Subcommand, Debug)]
enum QrCommand {
    /// Scan QRCode login to get a token
    Login,
    /// Generate a QRCode
    Generate,
    /// Query the QRCode login result
    #[command(arg_required_else_help = true)]
    Query {
        /// Query parameter sid
        #[arg(long)]
        sid: String,
    },
}

pub fn start_periodic_invalidate(cache: Arc<Cache>, secs: u64) {
    tokio::spawn(async move {
        let mut ticker = interval(Duration::from_secs(secs));
        loop {
            ticker.tick().await;
            cache.invalidate_all();
        }
    });
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> anyhow::Result<()> {
    let opt = Opt::parse();
    if env::var("RUST_LOG").is_err() {
        if opt.debug {
            unsafe { env::set_var("RUST_LOG", "quarkdrive_webdav=debug,reqwest=debug"); }
        } else {
            unsafe { env::set_var("RUST_LOG", "quarkdrive_webdav=info,reqwest=warn"); }
        }
    }
    let fmt_builder = tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_timer(tracing_subscriber::fmt::time::time());
    if let Some(ref log_path) = opt.log_file {
        let writer = log_writer::RotatingFileMakeWriter::new(
            log_path,
            log_writer::MAX_LOG_FILE_SIZE,
        )?;
        fmt_builder.with_ansi(false).with_writer(writer).init();
    } else {
        fmt_builder.init();
    }

    let cookie_str = resolve_quark_cookie(opt.quark_cookie, opt.quark_cookie_file)?;
    let init_cookie = parse_cookies(&cookie_str)?;
    let drive_config = DriveConfig {
        api_base_url: "https://drive.quark.cn".to_string(),
        cookie: init_cookie,
    };
    let auth_user = opt.auth_user;
    let auth_password = opt.auth_password;
    if (auth_user.is_some() && auth_password.is_none())
        || (auth_user.is_none() && auth_password.is_some())
    {
        bail!("auth-user and auth-password must be specified together.");
    }

    let tls_config = match (opt.tls_cert, opt.tls_key) {
        (Some(cert), Some(key)) => Some((cert, key)),
        (None, None) => None,
        _ => bail!("tls-cert and tls-key must be specified together."),
    };
    let mem_total = prefetch::read_mem_total_bytes();
    let r = prefetch::resolve(
        mem_total,
        opt.prefetch_chunk_mb,
        opt.prefetch_ahead,
        opt.prefetch_max_downloads,
        opt.chunk_cache_mb,
    );
    info!(
        mem_total_mb = mem_total.map(|b| b / (1024 * 1024)),
        chunk_mb = r.chunk_mb,
        ahead = r.ahead,
        max_downloads = r.max_downloads,
        cache_mb = r.cache_mb,
        est_peak_mb = r.cache_mb.saturating_add((r.max_downloads as u64).saturating_mul(r.chunk_mb)),
        "prefetch config resolved"
    );
    let drive = QuarkDrive::new(drive_config)?;
    let mut fs = QuarkDriveFileSystem::new(drive, opt.root, opt.cache_size, opt.cache_ttl)?;
    fs.set_no_trash(opt.no_trash)
        .set_read_only(opt.read_only)
        .set_upload_buffer_size(opt.upload_buffer_size)
        .set_skip_upload_same_size(opt.skip_upload_same_size)
        .set_prefer_http_download(opt.prefer_http_download)
        .set_upload_wait_timeout(opt.upload_wait_timeout)
        .set_upload_temp_file_path(opt.upload_temp_file_path)
        .set_chunk_cache_bytes(r.cache_mb.saturating_mul(1024 * 1024))
        .set_prefetch_config(prefetch::PrefetchConfig::new(
            r.chunk_mb.saturating_mul(1024 * 1024),
            r.ahead,
            r.max_downloads,
        ));
    let cache = Arc::new(fs.dir_cache.clone());
    start_periodic_invalidate(cache.clone(), opt.refresh_cache_secs_interval);
    let fs_for_browser = fs.clone();
    let strip_prefix = opt.strip_prefix.clone();
    let mut dav_server_builder = DavHandler::builder()
        .filesystem(Box::new(fs))
        .locksystem(MemLs::new())
        .read_buf_size(opt.read_buffer_size)
        .autoindex(opt.auto_index)
        .redirect(opt.redirect);
    if let Some(prefix) = opt.strip_prefix {
        dav_server_builder = dav_server_builder.strip_prefix(prefix);
    }

    let dav_server = dav_server_builder.build_handler();
    debug!(
        read_buffer_size = opt.read_buffer_size,
        auto_index = opt.auto_index,
        "webdav handler initialized"
    );

    let server = WebDavServer {
        host: opt.host,
        port: opt.port,
        auth_user,
        auth_password,
        tls_config,
        handler: dav_server,
        fs: fs_for_browser,
        strip_prefix,
    };

    #[cfg(not(unix))]
    server.serve().await?;
    #[cfg(unix)]
    {
        let signals = Signals::new([SIGHUP])?;
        let handle = signals.handle();
        let signals_task = tokio::spawn(handle_signals(signals, cache));

        server.serve().await?;

        // Terminate the signal stream.
        handle.close();
        signals_task.await?;
    }
    Ok(())
}

/// 从命令行参数或文件解析夸克网盘 Cookie 字符串；两者互斥，均未提供时返回错误
fn resolve_quark_cookie(
    quark_cookie: Option<String>,
    quark_cookie_file: Option<PathBuf>,
) -> anyhow::Result<String> {
    let inline_cookie = quark_cookie
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let cookie_file = quark_cookie_file.filter(|p| !p.as_os_str().is_empty());

    match (inline_cookie, cookie_file) {
        (Some(_), Some(_)) => {
            bail!("--quark-cookie and --quark-cookie-file cannot be specified together.");
        }
        (Some(cookie), None) => Ok(cookie),
        (None, Some(path)) => {
            let content = std::fs::read_to_string(&path)
                .with_context(|| format!("failed to read quark cookie file: {}", path.display()))?;
            let normalized = content
                .lines()
                .map(str::trim)
                .filter(|line| !line.is_empty() && !line.starts_with('#'))
                .collect::<Vec<_>>()
                .join("; ");
            if normalized.is_empty() {
                bail!("quark cookie file is empty: {}", path.display());
            }
            Ok(normalized)
        }
        (None, None) => {
            bail!("QUARK_COOKIE or QUARK_COOKIE_FILE must be specified. Please set it in the environment or use --quark-cookie / --quark-cookie-file option.");
        }
    }
}

/// 将分号分隔的 Cookie 字符串解析为键值映射
fn parse_cookies(cookie_str: &str) -> anyhow::Result<Arc<DashMap<String, String>>> {
    let init_cookie = Arc::new(DashMap::new());
    for pair in cookie_str.split(';') {
        if let Some((k, v)) = pair.trim().split_once('=') {
            let key = k.trim();
            let val = v.trim();
            if !key.is_empty() {
                init_cookie.insert(key.to_string(), val.to_string());
            }
        }
    }
    if init_cookie.is_empty() {
        bail!("no valid cookie entries found in quark cookie.");
    }
    Ok(init_cookie)
}

#[cfg(unix)]
async fn handle_signals(mut signals: Signals, dir_cache: Arc<Cache>) {
    while let Some(signal) = signals.next().await {
        match signal {
            SIGHUP => {
                dir_cache.invalidate_all();
                info!("directory cache invalidated by SIGHUP");
            }
            _ => unreachable!(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_upload_temp_file_path_default() {
        let opt = Opt::try_parse_from(["quarkdrive-webdav"]).unwrap();
        assert_eq!(opt.upload_temp_file_path, PathBuf::from("/tmp"));
    }

    #[test]
    fn test_upload_temp_file_path_custom() {
        let opt = Opt::try_parse_from([
            "quarkdrive-webdav",
            "--upload-temp-file-path",
            "/var/tmp/quark",
        ])
        .unwrap();
        assert_eq!(opt.upload_temp_file_path, PathBuf::from("/var/tmp/quark"));
    }

    #[test]
    fn test_log_file_default_is_none() {
        let opt = Opt::try_parse_from(["quarkdrive-webdav"]).unwrap();
        assert_eq!(opt.log_file, None);
    }

    #[test]
    fn test_log_file_custom_path() {
        let opt = Opt::try_parse_from([
            "quarkdrive-webdav",
            "--log-file",
            "/var/log/quarkdrive-webdav.log",
        ])
        .unwrap();
        assert_eq!(
            opt.log_file,
            Some(PathBuf::from("/var/log/quarkdrive-webdav.log"))
        );
    }

    #[test]
    fn test_chunk_cache_mb_default_is_none() {
        let opt = Opt::try_parse_from(["quarkdrive-webdav"]).unwrap();
        assert_eq!(opt.chunk_cache_mb, None);
    }

    #[test]
    fn test_prefetch_chunk_mb_custom() {
        let opt = Opt::try_parse_from(["quarkdrive-webdav", "--prefetch-chunk-mb", "4"]).unwrap();
        assert_eq!(opt.prefetch_chunk_mb, Some(4));
    }

    #[test]
    fn test_quark_cookie_file_default_is_none() {
        let opt = Opt::try_parse_from(["quarkdrive-webdav"]).unwrap();
        assert_eq!(opt.quark_cookie_file, None);
    }

    #[test]
    fn test_quark_cookie_file_custom_path() {
        let opt = Opt::try_parse_from([
            "quarkdrive-webdav",
            "--quark-cookie-file",
            "/etc/quarkdrive/cookie.txt",
        ])
        .unwrap();
        assert_eq!(
            opt.quark_cookie_file,
            Some(PathBuf::from("/etc/quarkdrive/cookie.txt"))
        );
    }

    #[test]
    fn test_resolve_quark_cookie_inline() {
        let cookie = resolve_quark_cookie(Some("  a=1; b=2 \n".to_string()), None).unwrap();
        assert_eq!(cookie, "a=1; b=2");
    }

    #[test]
    fn test_resolve_quark_cookie_from_file() {
        let path = env::temp_dir().join(format!(
            "quarkdrive_cookie_test_{}.txt",
            std::process::id()
        ));
        std::fs::write(&path, "# comment\n\n  __pus=abc; __kp=def \r\n__puus=ghi;\n").unwrap();
        let res = resolve_quark_cookie(None, Some(path.clone()));
        let _ = std::fs::remove_file(&path);
        let cookie = res.unwrap();
        assert_eq!(cookie, "__pus=abc; __kp=def; __puus=ghi;");
        let parsed = parse_cookies(&cookie).unwrap();
        assert_eq!(parsed.get("__pus").unwrap().value(), "abc");
        assert_eq!(parsed.get("__kp").unwrap().value(), "def");
        assert_eq!(parsed.get("__puus").unwrap().value(), "ghi");
    }

    #[test]
    fn test_resolve_quark_cookie_empty_inline_falls_back_to_file() {
        let path = env::temp_dir().join(format!(
            "quarkdrive_cookie_fallback_{}.txt",
            std::process::id()
        ));
        std::fs::write(&path, "a=1; b=2\n").unwrap();
        let res = resolve_quark_cookie(Some("   ".to_string()), Some(path.clone()));
        let _ = std::fs::remove_file(&path);
        assert_eq!(res.unwrap(), "a=1; b=2");
    }

    #[test]
    fn test_resolve_quark_cookie_rejects_both() {
        let err = resolve_quark_cookie(
            Some("a=1".to_string()),
            Some(PathBuf::from("/tmp/cookie.txt")),
        )
        .unwrap_err();
        assert!(err.to_string().contains("cannot be specified together"));
    }

    #[test]
    fn test_resolve_quark_cookie_rejects_missing_both() {
        let err = resolve_quark_cookie(None, None).unwrap_err();
        assert!(err.to_string().contains("QUARK_COOKIE"));
    }

    #[test]
    fn test_resolve_quark_cookie_rejects_empty_file() {
        let path = env::temp_dir().join(format!(
            "quarkdrive_cookie_empty_{}.txt",
            std::process::id()
        ));
        std::fs::write(&path, "  # only comment\n\n").unwrap();
        let res = resolve_quark_cookie(None, Some(path.clone()));
        let _ = std::fs::remove_file(&path);
        assert!(res.unwrap_err().to_string().contains("empty"));
    }

    #[test]
    fn test_resolve_quark_cookie_rejects_missing_file() {
        let path = env::temp_dir().join("quarkdrive_nonexistent_cookie_file_12345.txt");
        let err = resolve_quark_cookie(None, Some(path)).unwrap_err();
        assert!(err.to_string().contains("failed to read quark cookie file"));
    }

    #[test]
    fn test_parse_cookies_rejects_invalid_content() {
        let err = parse_cookies("invalid_without_equals").unwrap_err();
        assert!(err.to_string().contains("no valid cookie entries"));
    }
}
