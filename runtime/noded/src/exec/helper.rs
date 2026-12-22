//! Single-exchange guest helpers. Both pipes and stdin must make progress
//! together, and an output limit must abort even when the writer never stops.

use std::io;
use std::os::unix::process::ExitStatusExt;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};

use super::access::{AccessError, Entry, Lookup};
use crate::node_pipeline::NodePipeline;
use crate::registry::Registration;
use crate::upload_archive::Upload;

pub const MAX_HELPER_OUTPUT: usize = 64 * 1024;
const MAX_CONTROL_STDOUT: usize = 2 * 1024 * 1024;

pub enum Helper {
    File { argv: Vec<String>, input: Option<Upload>, max_stdout: usize },
    Control { request: Bytes, guest_timeout_ms: u64, timeout: Duration },
}

#[derive(Debug)]
pub struct Output {
    pub exit_code: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

#[derive(Debug)]
pub enum Failure {
    Access(AccessError),
    OutputTooLarge,
    TimedOut,
    Failed(String),
}

impl From<io::Error> for Failure {
    fn from(err: io::Error) -> Self {
        Self::Failed(err.to_string())
    }
}

pub type Exchange = Pin<Box<dyn Future<Output = Result<Output, Failure>> + Send>>;

pub trait GuestNode: Send + Sync + 'static {
    fn lookup(&self, id: &str, kind: Lookup) -> Result<Arc<Registration>, AccessError>;
    fn run(self: Arc<Self>, target: Arc<Registration>, helper: Helper) -> Exchange;
}

impl dyn GuestNode {
    pub(crate) async fn resolve(self: &Arc<Self>, id: String, kind: Lookup) -> Result<Arc<Registration>, AccessError> {
        let node = self.clone();
        tokio::task::spawn_blocking(move || node.lookup(&id, kind)).await.map_err(|_| AccessError::Unavailable)?
    }
}

impl GuestNode for NodePipeline {
    fn lookup(&self, id: &str, kind: Lookup) -> Result<Arc<Registration>, AccessError> {
        self.lookup_guest(id, kind)
    }

    fn run(self: Arc<Self>, target: Arc<Registration>, helper: Helper) -> Exchange {
        Box::pin(async move {
            // Helpers keep both guards through the exchange. A control attempt
            // counts as activity only after a successful supervisor response.
            let (lease, _lock) = self.enter(target.clone(), Entry::Helper).await.map_err(Failure::Access)?;
            let config = &self.config().exec;
            let mut argv = vec![config.runsc.display().to_string(), format!("--root={}", config.runtime_root.display()), "exec".into()];
            let container = target.container_id.clone();
            match helper {
                Helper::File { argv: args, input, max_stdout } => {
                    argv.push(container);
                    argv.extend(args);
                    lease.touch();
                    let result = run_bounded(&argv, input.as_ref(), Limits::File(max_stdout)).await;
                    lease.touch();
                    result
                }
                Helper::Control { request, guest_timeout_ms, timeout } => {
                    argv.extend(["--user=0:0".into(), container, "/.ucloud-job-init".into(), "ctl".into(),
                        "--timeout".into(), format!("{guest_timeout_ms}ms")]);
                    let output = run_bounded(&argv, Some(&Upload::Bytes(request)), Limits::Control(timeout)).await?;
                    if output.exit_code == 0 {
                        lease.touch();
                    }
                    Ok(output)
                }
            }
        })
    }
}

pub enum Limits {
    File(usize),
    Control(Duration),
}

struct ProcessGroup(Option<u32>);

impl Drop for ProcessGroup {
    fn drop(&mut self) {
        if let Some(pid) = self.0 {
            // SAFETY: the unreaped child leads the group created by process_group(0).
            unsafe { libc::kill(-(pid as libc::pid_t), libc::SIGKILL) };
        }
    }
}

async fn read_pipe(mut reader: impl AsyncRead + Unpin, limit: usize, truncate: bool) -> Result<Vec<u8>, Failure> {
    let (mut out, mut buffer) = (Vec::new(), vec![0u8; 64 * 1024]);
    loop {
        let n = reader.read(&mut buffer).await?;
        if n == 0 {
            return Ok(out);
        }
        let room = limit - out.len();
        if n > room && !truncate {
            return Err(Failure::OutputTooLarge);
        }
        out.extend_from_slice(&buffer[..n.min(room)]);
    }
}

pub async fn run_bounded(argv: &[String], input: Option<&Upload>, limits: Limits) -> Result<Output, Failure> {
    let (program, args) = argv.split_first().ok_or_else(|| Failure::Failed("empty helper command".into()))?;
    let (max_stdout, failure) = match limits {
        Limits::File(max) => (max, "file exec failed to start"),
        Limits::Control(_) => (MAX_CONTROL_STDOUT, "managed process control could not start"),
    };
    let stdin = match input {
        None => Stdio::null(),
        Some(Upload::File(staged)) => Stdio::from(staged.file.try_clone()?),
        Some(Upload::Bytes(_)) => Stdio::piped(),
    };
    let mut child = tokio::process::Command::new(program)
        .args(args).stdin(stdin).stdout(Stdio::piped()).stderr(Stdio::piped())
        .process_group(0).kill_on_drop(true).spawn()
        .map_err(|e| Failure::Failed(format!("{failure}: {e}")))?;
    let mut group = ProcessGroup(child.id());
    let stdin = child.stdin.take();
    let write = async move {
        if let (Some(mut pipe), Some(Upload::Bytes(bytes))) = (stdin, input) {
            let _ = pipe.write_all(bytes).await;
        }
        Ok(())
    };
    let stdout = read_pipe(child.stdout.take().unwrap(), max_stdout, false);
    let diagnostics = child.stderr.take().unwrap();
    let stderr = async {
        match limits {
            Limits::File(_) => read_pipe(diagnostics, MAX_HELPER_OUTPUT, false).await,
            // Diagnostics are best effort. Drain the pipe even after filling
            // the prefix so the supervisor can still deliver its answer.
            Limits::Control(_) => Ok(read_pipe(diagnostics, MAX_HELPER_OUTPUT, true).await.unwrap_or_default()),
        }
    };
    let exchange = async {
        let (stdout, stderr, ()) = tokio::try_join!(stdout, stderr, write)?;
        let status = child.wait().await?;
        group.0 = None;
        let exit_code = status.code().unwrap_or_else(|| -status.signal().unwrap_or(1));
        Ok(Output { exit_code, stdout, stderr })
    };
    match limits {
        Limits::Control(timeout) => tokio::time::timeout(timeout, exchange).await.map_err(|_| Failure::TimedOut)?,
        Limits::File(_) => {
            let result = exchange.await;
            if result.is_err() {
                drop(group);
                let _ = child.wait().await;
            }
            result
        }
    }
}
