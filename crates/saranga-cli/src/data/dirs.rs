//! Where the data tools find a broker's data (`DataAbstract`,
//! `Configurable.readConfiguration`) and the lock they hold on an instance
//! (`LockAbstract`).

use std::fs::File;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use anyhow::Context;
use clap::Args;

/// `--bindings`, `--journal`, `--paging`, `--large-messages`, `--broker`,
/// the configuration URI and `--verbose`.
#[derive(Args, Clone, Default)]
pub struct DataDirArgs {
    /// The folder used for bindings. Default: read from broker.xml.
    #[arg(long)]
    pub bindings: Option<PathBuf>,
    /// The folder used for normal messages. Default: read from broker.xml.
    #[arg(long)]
    pub journal: Option<PathBuf>,
    /// The folder used for paged messages. Default: read from broker.xml.
    #[arg(long)]
    pub paging: Option<PathBuf>,
    /// The folder used for large-messages. Default: read from broker.xml.
    #[arg(long)]
    pub large_messages: Option<PathBuf>,
    /// Override the broker configuration from the bootstrap.xml.
    #[arg(long)]
    pub broker: Option<String>,
    /// Broker Configuration URI. Default:
    /// xml:${ARTEMIS_INSTANCE}/etc/bootstrap.xml.
    pub configuration: Option<String>,
    /// Print additional information.
    #[arg(long)]
    pub verbose: bool,
}

/// `DBOption`'s `--f`, `--output` and JDBC options, of `print`, `exp` and
/// `recover`.
#[derive(Args, Clone, Default)]
pub struct DbArgs {
    /// This will allow certain tools like print-data to be performed
    /// ignoring any running servers. WARNING: Changing data concurrently
    /// with a running broker may damage your data. Be careful with this
    /// option.
    #[arg(long = "f")]
    pub ignore_lock: bool,
    /// Output name for the file.
    #[arg(long)]
    pub output: Option<PathBuf>,
    #[command(flatten)]
    pub jdbc: JdbcArgs,
}

/// `DBOption`'s JDBC journal options. Saranga has no JDBC journal:
/// `--jdbc` is refused, and the others are taken and unused, as Artemis
/// leaves them unused without it.
#[derive(Args, Clone, Debug, Default)]
pub struct JdbcArgs {
    /// Whether to store message data in JDBC instead of local files.
    /// Saranga does not: --jdbc (true) is refused.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub jdbc: Option<bool>,
    /// Name of the jdbc bindings table.
    #[arg(long = "jdbc-bindings-table-name", hide = true)]
    pub bindings_table_name: Option<String>,
    /// Name of the jdbc messages table.
    #[arg(long = "jdbc-message-table-name", hide = true)]
    pub message_table_name: Option<String>,
    /// Name of the large messages table.
    #[arg(long = "jdbc-large-message-table-name", hide = true)]
    pub large_message_table_name: Option<String>,
    /// Name of the page store messages table.
    #[arg(long = "jdbc-page-store-table-name", hide = true)]
    pub page_store_table_name: Option<String>,
    /// Name of the jdbc node manager table.
    #[arg(long = "jdbc-node-manager-table-name", hide = true)]
    pub node_manager_table_name: Option<String>,
    /// The URL used for the database connection.
    #[arg(long = "jdbc-connection-url", hide = true)]
    pub connection_url: Option<String>,
    /// JDBC driver classname.
    #[arg(long = "jdbc-driver-class-name", hide = true)]
    pub driver_class_name: Option<String>,
    /// JDBC username.
    #[arg(long = "jdbc-user", hide = true)]
    pub user: Option<String>,
    /// JDBC password.
    #[arg(long = "jdbc-password", hide = true)]
    pub password: Option<String>,
}

/// The data folders `artemis run` takes, as `DataAbstract`'s, and does not
/// use.
#[derive(Args, Clone, Debug, Default)]
pub struct FolderArgs {
    /// The folder used for bindings. Default: read from broker.xml.
    #[arg(long = "bindings")]
    pub bindings: Option<PathBuf>,
    /// The folder used for normal messages. Default: read from broker.xml.
    #[arg(long = "journal")]
    pub journal: Option<PathBuf>,
    /// The folder used for paged messages. Default: read from broker.xml.
    #[arg(long = "paging")]
    pub paging: Option<PathBuf>,
    /// The folder used for large-messages. Default: read from broker.xml.
    #[arg(long = "large-messages")]
    pub large_messages: Option<PathBuf>,
}

impl DbArgs {
    /// The CLI lock (`OptionalLocking`): none taken with `--f`. `--jdbc`
    /// is refused first.
    pub fn lock(&self) -> anyhow::Result<CliLock> {
        if self.jdbc.jdbc == Some(true) {
            return Err(crate::client::CliError(
                "saranga data does not support --jdbc: that is Artemis's JDBC journal; a broker with database-storage is read from its broker.xml".to_owned(),
            )
            .into());
        }
        let instance = crate::client::instance_dir();
        match instance {
            Some(_) if self.ignore_lock => Ok(CliLock(None)),
            _ => CliLock::take(instance.as_deref()),
        }
    }

    /// Where the tool writes: stdout, or `--output`. The file is written
    /// beside its place and put there by [`Output::finish`], once the tool
    /// has succeeded: a run that fails (a directory missing, a body that
    /// cannot be read) leaves the file there as it was. Artemis opens the
    /// file, emptying it, before the tool runs.
    pub fn out(&self) -> anyhow::Result<Output> {
        Ok(Output(match &self.output {
            Some(p) => {
                let dir = match p.parent() {
                    Some(d) if !d.as_os_str().is_empty() => d,
                    _ => std::path::Path::new("."),
                };
                let mut b = tempfile::Builder::new();
                b.prefix(".saranga-output-");
                // As File::create makes it, the umask applied.
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    b.permissions(std::fs::Permissions::from_mode(0o666));
                }
                let tmp = b
                    .tempfile_in(dir)
                    .with_context(|| format!("creating {}", p.display()))?;
                Target::File {
                    tmp,
                    dest: p.clone(),
                }
            }
            None => Target::Stdout(std::io::stdout()),
        }))
    }
}

/// A tool's output, from [`DbArgs::out`].
pub struct Output(Target);

enum Target {
    Stdout(std::io::Stdout),
    File {
        tmp: tempfile::NamedTempFile,
        dest: PathBuf,
    },
}

impl Output {
    /// The tool succeeded: the output is flushed and, for `--output`, put in
    /// the file's place. Dropped without this, a file written goes away.
    pub fn finish(self) -> anyhow::Result<()> {
        match self.0 {
            Target::Stdout(mut s) => Ok(s.flush()?),
            Target::File { mut tmp, dest } => {
                tmp.flush()?;
                tmp.persist(&dest)
                    .map_err(|e| e.error)
                    .with_context(|| format!("writing {}", dest.display()))?;
                Ok(())
            }
        }
    }
}

impl std::io::Write for Output {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match &mut self.0 {
            Target::Stdout(s) => s.write(buf),
            Target::File { tmp, .. } => tmp.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match &mut self.0 {
            Target::Stdout(s) => s.flush(),
            Target::File { tmp, .. } => tmp.flush(),
        }
    }
}

/// The data directories, and the journal settings a tool reading them needs.
pub struct DataDirs {
    pub bindings: PathBuf,
    pub journal: PathBuf,
    pub paging: PathBuf,
    pub large_messages: PathBuf,
    /// `getJournalRetentionLocation` and its settings, from broker.xml.
    pub retention: Option<saranga_journal::Retention>,
    /// broker.xml, where there is one.
    pub config: Option<saranga_config::BrokerConfig>,
    /// The broker instance, if the tool runs in one.
    pub instance: Option<PathBuf>,
}

impl DataDirs {
    /// The relational store of the instance's broker.xml, if it uses one.
    pub fn database(&self) -> Option<saranga_server::storage::DatabaseConfig> {
        let config = self.config.as_ref()?;
        let dir = self.instance.as_deref()?;
        saranga_server::config::storage_config(config, dir).database
    }
}

impl DataDirArgs {
    /// The directories given, else those of the instance's broker.xml,
    /// else `./data/*` outside an instance. Each must exist
    /// (`DBOption.getParameterConfiguration`).
    pub fn resolve(&self) -> anyhow::Result<DataDirs> {
        let mut dirs = self.unchecked()?;
        // The directories from the configuration are made absolute
        // (`getAbsolutePath`), the ones given are not.
        let cwd = std::env::current_dir().unwrap_or_default();
        for (dir, given) in [
            (&mut dirs.bindings, &self.bindings),
            (&mut dirs.journal, &self.journal),
            (&mut dirs.paging, &self.paging),
            (&mut dirs.large_messages, &self.large_messages),
        ] {
            if given.is_none() && dir.is_relative() {
                *dir = cwd.join(&*dir);
            }
            check_exists(dir)?;
        }
        Ok(dirs)
    }

    /// As [`DataDirArgs::resolve`], whether they exist or not.
    pub fn unchecked(&self) -> anyhow::Result<DataDirs> {
        let instance = crate::client::instance_dir();
        let configured = self.configured(instance.as_deref())?;
        let mut retention = None;
        let (config, defaults) = match configured {
            Some((config, dir)) => {
                let s = saranga_server::config::storage_config(&config, &dir);
                let d = [
                    s.bindings.directory.clone(),
                    s.messages.directory.clone(),
                    s.paging.clone(),
                    s.large_messages.clone(),
                ];
                retention = s.messages.retention.clone();
                (Some(config), d)
            }
            None => {
                // `./data` under the broker instance `.`.
                let data = Path::new(".").join(".").join("data");
                (
                    None,
                    [
                        data.join("bindings"),
                        data.join("journal"),
                        data.join("paging"),
                        data.join("largemessages"),
                    ],
                )
            }
        };
        let [b, j, p, l] = defaults;
        let dirs = DataDirs {
            bindings: self.bindings.clone().unwrap_or(b),
            journal: self.journal.clone().unwrap_or(j),
            paging: self.paging.clone().unwrap_or(p),
            large_messages: self.large_messages.clone().unwrap_or(l),
            retention,
            config,
            instance,
        };
        Ok(dirs)
    }

    /// broker.xml (`--broker`, else the instance's) and the directory its
    /// relative data directories are under.
    fn configured(
        &self,
        instance: Option<&Path>,
    ) -> anyhow::Result<Option<(saranga_config::BrokerConfig, PathBuf)>> {
        let options = crate::instance::Options::default();
        let configuration = self.configuration.as_deref().filter(|c| !c.is_empty());
        let inst = match (&self.broker, instance) {
            (None, _) if configuration.is_some() => {
                let bootstrap = crate::instance::bootstrap_path(configuration.unwrap_or_default())
                    .map_err(|e| crate::client::ConfigurationError(e.to_string()))?;
                let etc = crate::client::instance_etc()
                    .or_else(|| bootstrap.parent().map(Path::to_path_buf))
                    .unwrap_or_default();
                crate::instance::Instance::from_bootstrap(&etc, &bootstrap, options)?
            }
            (Some(b), _) => {
                let path = b
                    .trim_start_matches("xml:")
                    .trim_start_matches("file:")
                    .trim_start_matches("//");
                crate::instance::Instance::from_broker_xml(Path::new(path), options)?
            }
            (None, Some(_)) => match crate::client::instance_etc() {
                Some(etc) => crate::instance::Instance::from_etc(&etc, options)?,
                None => return Ok(None),
            },
            (None, None) => return Ok(None),
        };
        let config = inst.broker_config()?;
        Ok(Some((config, inst.dir)))
    }
}

/// `DataAbstract.checkIfDirectoryExists`.
fn check_exists(dir: &Path) -> anyhow::Result<()> {
    if !dir.exists() {
        anyhow::bail!(
            "Could not find folder: {}, please pass --bindings, --journal and --paging as arguments",
            dir.display()
        );
    }
    Ok(())
}

/// `LockAbstract`: in an instance, `<instance>/lock/cli.lock`, held while
/// the tool runs; outside one, a warning.
pub struct CliLock(#[allow(dead_code)] Option<File>);

impl CliLock {
    pub fn take(instance: Option<&Path>) -> anyhow::Result<Self> {
        let Some(instance) = instance else {
            eprintln!(
                "Warning: You are running a data tool outside of any broker instance. Modifying data on a running server might break the server's data"
            );
            eprintln!();
            return Ok(Self(None));
        };
        Self::hold(instance)
    }

    /// The lock of an instance (`lockCLI`).
    pub fn hold(instance: &Path) -> anyhow::Result<Self> {
        let place = instance.join("lock");
        std::fs::create_dir_all(&place).with_context(|| format!("creating {}", place.display()))?;
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(place.join("cli.lock"))
            .with_context(|| format!("opening {}", place.join("cli.lock").display()))?;
        if file.try_lock().is_err() {
            return Err(crate::client::CliError(format!(
                "Error: There is another process using the server at {}. Cannot start the process!",
                place.display()
            ))
            .into());
        }
        Ok(Self(Some(file)))
    }
}

/// The message of the `FileNotFoundException` Java throws opening a file:
/// the path, then the system's reason in parentheses.
pub fn file_not_found(path: &Path, e: &std::io::Error) -> String {
    let reason = e.to_string();
    let reason = reason.split(" (os error").next().unwrap_or(&reason);
    format!(
        "{} ({})",
        java_file_path(path),
        reason.trim_end_matches('.')
    )
}

/// `File.getPath`: the path as `java.io.File` normalizes it, with the
/// platform's separator.
pub fn java_file_path(path: &Path) -> String {
    let text = path.display().to_string();
    if cfg!(windows) {
        text.replace('/', "\\")
    } else {
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_held_lock_is_a_cli_exception() {
        let dir = tempfile::tempdir().unwrap();
        let _held = CliLock::hold(dir.path()).unwrap();
        let e = CliLock::hold(dir.path()).err().unwrap();
        let e = e.downcast_ref::<crate::client::CliError>().unwrap();
        assert!(e.0.starts_with("Error: There is another process using the server at "));
    }

    #[test]
    fn file_not_found_is_as_java_reports_it() {
        let e = std::io::Error::from_raw_os_error(2);
        let reason = e.to_string();
        let reason = reason.split(" (os error").next().unwrap();
        assert_eq!(
            file_not_found(Path::new("nosuch"), &e),
            format!("nosuch ({})", reason.trim_end_matches('.'))
        );
        assert!(!file_not_found(Path::new("x"), &e).contains("os error"));
    }

    #[test]
    fn the_parameter_directories_include_large_messages() {
        let dir = tempfile::tempdir().unwrap();
        let [b, j, p] = ["b", "j", "p"].map(|d| {
            std::fs::create_dir(dir.path().join(d)).unwrap();
            Some(dir.path().join(d))
        });
        let mut args = DataDirArgs {
            bindings: b,
            journal: j,
            paging: p,
            large_messages: Some(dir.path().join("l")),
            broker: None,
            ..DataDirArgs::default()
        };
        let e = args.resolve().err().unwrap().to_string();
        assert!(e.starts_with("Could not find folder: "), "{e}");
        assert!(
            e.contains(&dir.path().join("l").display().to_string()),
            "{e}"
        );
        args.large_messages = args.bindings.clone();
        assert!(args.resolve().is_ok());
    }
}

#[cfg(test)]
mod output_tests {
    use std::io::Write;

    use super::DbArgs;

    fn args(output: &std::path::Path) -> DbArgs {
        DbArgs {
            output: Some(output.to_path_buf()),
            ..Default::default()
        }
    }

    /// A tool's `--output` file changes only when the tool finishes: written
    /// and dropped, the file is as it was; finished, it holds the output.
    #[test]
    fn output_replaces_the_file_only_when_finished() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out.txt");
        std::fs::write(&path, b"before").unwrap();
        let mut out = args(&path).out().unwrap();
        out.write_all(b"after").unwrap();
        out.flush().unwrap();
        assert_eq!(
            std::fs::read(&path).unwrap(),
            b"before",
            "written over before the end"
        );
        drop(out);
        assert_eq!(std::fs::read(&path).unwrap(), b"before");
        let mut out = args(&path).out().unwrap();
        out.write_all(b"after").unwrap();
        out.finish().unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"after");
        // Nothing is left behind beside it.
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}
