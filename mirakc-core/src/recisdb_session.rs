//! Control of a persistent `recisdb session` process.

use std::io;
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::process::Stdio;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, DuplexStream};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, oneshot};

struct Tune {
    channel: String,
    output: DuplexStream,
    result: oneshot::Sender<io::Result<()>>,
}

pub(crate) struct RecisdbSession {
    child: Child,
    requests: mpsc::Sender<Tune>,
}

impl RecisdbSession {
    pub(crate) fn matches(command: &str) -> bool {
        let Ok(words) = shell_words::split(command) else { return false };
        words.first().and_then(|word| std::path::Path::new(word).file_name())
            .is_some_and(|name| name == "recisdb") && words.get(1).is_some_and(|word| word == "session")
    }

    pub(crate) fn spawn(command: &str) -> io::Result<Self> {
        let words = shell_words::split(command).map_err(io::Error::other)?;
        let mut fds = [0; 2];
        if unsafe { libc::pipe(fds.as_mut_ptr()) } < 0 { return Err(io::Error::last_os_error()); }
        let read = unsafe { OwnedFd::from_raw_fd(fds[0]) };
        let write = unsafe { OwnedFd::from_raw_fd(fds[1]) };
        for fd in fds {
            if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
                return Err(io::Error::last_os_error());
            }
        }
        let mut command = Command::new(&words[0]);
        command.args(&words[1..]).stdin(Stdio::piped()).stdout(Stdio::piped())
            .stderr(Stdio::inherit()).kill_on_drop(true);
        unsafe {
            command.as_std_mut().pre_exec(move || {
                if libc::dup2(fds[1], 3) < 0 { return Err(io::Error::last_os_error()); }
                if fds[1] == 3 && libc::fcntl(3, libc::F_SETFD, 0) < 0 { return Err(io::Error::last_os_error()); }
                Ok(())
            });
        }
        let mut child = command.spawn()?;
        drop(write);
        let input = child.stdin.take().unwrap();
        let output = child.stdout.take().unwrap();
        let responses = tokio::fs::File::from_std(std::fs::File::from(read));
        let (requests, receiver) = mpsc::channel(1);
        tokio::spawn(run(input, output, responses, receiver));
        Ok(Self { child, requests })
    }

    pub(crate) async fn tune(&self, channel: &str) -> io::Result<DuplexStream> {
        let (writer, reader) = tokio::io::duplex(64 * 1024);
        let (result, reply) = oneshot::channel();
        self.requests.send(Tune { channel: channel.to_string(), output: writer, result }).await
            .map_err(io::Error::other)?;
        reply.await.map_err(io::Error::other)??;
        Ok(reader)
    }

    pub(crate) fn pid(&self) -> Option<u32> { self.child.id() }
}

impl Drop for RecisdbSession {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
        while let Ok(None) = self.child.try_wait() {
            std::thread::sleep(Duration::from_micros(100));
        }
    }
}

async fn run(
    mut control: tokio::process::ChildStdin,
    mut source: tokio::process::ChildStdout,
    responses: tokio::fs::File,
    mut requests: mpsc::Receiver<Tune>,
) {
    let mut responses = BufReader::new(responses).lines();
    let mut destination: Option<DuplexStream> = None;
    let mut bytes = vec![0; 32 * 1024];
    let mut id = 0u64;
    let mut pending: Option<Tune> = None;
    loop {
        if let Some(mut request) = pending.take() {
            destination = None;
            id += 1;
            let result = match tune(&mut control, &mut source, &mut responses, &mut bytes, id, &request.channel).await {
                Ok(n) => request.output.write_all(&bytes[..n]).await,
                Err(error) => Err(error),
            };
            if result.is_ok() { destination = Some(request.output); }
            let failed = result.is_err();
            let _ = request.result.send(result);
            if failed { break; }
            continue;
        }
        tokio::select! {
            line = responses.next_line() => {
                match line {
                    Ok(Some(line)) => tracing::error!(%line, "recisdb session failed"),
                    Ok(None) => tracing::error!("recisdb session control closed"),
                    Err(error) => tracing::error!(%error, "recisdb session control failed"),
                }
                break;
            }
            request = requests.recv() => {
                let Some(request) = request else { break };
                pending = Some(request);
            }
            read = source.read(&mut bytes) => {
                let Ok(n) = read else { break };
                if n == 0 { break; }
                if let Some(writer) = &mut destination {
                    tokio::select! {
                        result = writer.write_all(&bytes[..n]) => if result.is_err() { destination = None; },
                        request = requests.recv() => {
                            let Some(request) = request else { break };
                            pending = Some(request);
                        }
                    }
                }
            }
        }
    }
}

async fn tune(
    control: &mut tokio::process::ChildStdin,
    source: &mut tokio::process::ChildStdout,
    responses: &mut tokio::io::Lines<BufReader<tokio::fs::File>>,
    bytes: &mut [u8],
    id: u64,
    channel: &str,
) -> io::Result<usize> {
    control.write_all(format!("TUNE\t{id}\t{channel}\n").as_bytes()).await?;
    let deadline = tokio::time::sleep(Duration::from_secs(5));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = &mut deadline => return Err(io::Error::new(io::ErrorKind::TimedOut, "recisdb TUNE timed out")),
            read = source.read(bytes) => if read? == 0 { return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "recisdb stdout closed")); },
            line = responses.next_line() => {
                let line = line?.ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "recisdb control closed"))?;
                let mut fields = line.splitn(3, '\t');
                let kind = fields.next().unwrap_or("");
                let response_id = fields.next().unwrap_or("");
                if response_id != id.to_string() { continue; }
                match kind {
                    "READY" => break,
                    "ERROR" => return Err(io::Error::other(fields.next().unwrap_or("recisdb tune failed"))),
                    _ => return Err(io::Error::other(line)),
                }
            }
        }
    }
    while let Ok(Ok(n)) = tokio::time::timeout(Duration::from_millis(1), source.read(bytes)).await {
        if n == 0 { return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "recisdb stdout closed")); }
    }
    control.write_all(format!("START\t{id}\n").as_bytes()).await?;
    let deadline = tokio::time::sleep(Duration::from_secs(5));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = &mut deadline => return Err(io::Error::new(io::ErrorKind::TimedOut, "recisdb produced no data")),
            read = source.read(bytes) => {
                let n = read?;
                if n == 0 { return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "recisdb stdout closed")); }
                return Ok(n);
            }
            line = responses.next_line() => {
                let line = line?.ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "recisdb control closed"))?;
                return Err(io::Error::other(line));
            }
        }
    }
}
