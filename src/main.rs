use clap::Parser;
use futures::StreamExt;
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio_stream::{wrappers::ReceiverStream, Stream};
use tokio::task::JoinSet;

#[derive(Parser)]
#[command(
    version = "1.0.0",
    about = "run a command a scheduled task",
    long_about = None,
)]
struct Args {
    #[arg(short, long)]
    username: Option<String>,

    #[arg(short, long)]
    password: Option<String>,

    #[arg(required = true, trailing_var_arg = true)]
    command: Vec<String>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    if args.command.is_empty() {
        eprintln!("Error: No command specified");
        return Ok(());
    }

    let event_stream = run_command(args.command, None);

    let mut exit_code = None;

    tokio::pin!(event_stream);

    while let Some(event) = event_stream.next().await {
        match event {
            CommandEvent::Output { stream, line } => {
                match stream {
                    CommandStream::Stdout => println!("{}", line),
                    CommandStream::Stderr => eprintln!("{}", line),
                };
            }
            CommandEvent::Exit { code } => {
                exit_code = code;
            }
            CommandEvent::Error { message } => {
                eprintln!("Error: {}", message);
            }
        }
    }

    match exit_code {
        Some(code) => {
            std::process::exit(code);
        }
        None => {
            std::process::exit(-1);
        }
    }
}

#[derive(Debug, Clone)]
pub enum CommandEvent {
    Output {
        stream: CommandStream,
        line: String,
    },
    Exit {
        code: Option<i32>,
    },
    Error {
        message: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandStream {
    Stdout,
    Stderr,
}

pub fn run_command(
    command: Vec<String>,
    stdin_input: Option<String>,
) -> impl Stream<Item = CommandEvent> {
    let (tx, rx) = mpsc::channel(100);

    tokio::spawn(async move {
        run_command_internal(command, stdin_input, tx).await;
    });

    ReceiverStream::new(rx)
}

async fn run_command_internal(
    command: Vec<String>,
    stdin_input: Option<String>,
    tx: mpsc::Sender<CommandEvent>,
) {
    let command_program = &command[0];
    let command_args = &command[1..];

    let mut cmd = Command::new(&command_program);

    cmd.args(command_args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(e) => {
            let _ = tx.send(CommandEvent::Error {
                message: format!("Failed to spawn process '{:?}': {}", command, e),
            }).await;
            return;
        }
    };

    let mut tasks = JoinSet::new();

    if let (Some(stdin_input), Some(stdin_handle)) = (stdin_input, child.stdin.take()) {
        let tx_clone = tx.clone();
        tasks.spawn(async move {
            let mut stdin = stdin_handle;
            if let Err(e) = stdin.write_all(stdin_input.as_bytes()).await {
                let _ = tx_clone.send(CommandEvent::Error {
                    message: format!("Failed to write to stdin: {}", e),
                }).await;
            }
        });
    }

    if let Some(stdout) = child.stdout.take() {
        let tx_clone = tx.clone();
        tasks.spawn(async move {
            let reader = BufReader::new(stdout);
            let mut lines = reader.lines();

            while let Some(line) = lines.next_line().await.transpose() {
                match line {
                    Ok(line) => {
                        if tx_clone.send(CommandEvent::Output {
                            stream: CommandStream::Stdout,
                            line,
                        }).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        let _ = tx_clone.send(CommandEvent::Error {
                            message: format!("Error reading stdout: {}", e),
                        }).await;
                        break;
                    }
                }
            }
        });
    }

    if let Some(stderr) = child.stderr.take() {
        let tx_clone = tx.clone();
        tasks.spawn(async move {
            let reader = BufReader::new(stderr);
            let mut lines = reader.lines();

            while let Some(line) = lines.next_line().await.transpose() {
                match line {
                    Ok(line) => {
                        if tx_clone.send(CommandEvent::Output {
                            stream: CommandStream::Stderr,
                            line,
                        }).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        let _ = tx_clone.send(CommandEvent::Error {
                            message: format!("Error reading stderr: {}", e),
                        }).await;
                        break;
                    }
                }
            }
        });
    }

    let tx_exit = tx.clone();
    tasks.spawn(async move {
        match child.wait().await {
            Ok(status) => {
                let _ = tx_exit.send(CommandEvent::Exit {
                    code: status.code(),
                }).await;
            }
            Err(e) => {
                let _ = tx_exit.send(CommandEvent::Error {
                    message: format!("Error waiting for process: {}", e),
                }).await;
            }
        }
    });

    while let Some(result) = tasks.join_next().await {
        let _ = result;
    }
}