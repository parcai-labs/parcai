//! MCP server over stdio, plus the operator socket `parcai` talks to.
//!
//! Tool calls stay on stdin. Unwind and teardown arrive on `parcai.sock`
//! beside the step log, so the harness is not the thing that unwinds.

use std::io::{self, BufRead, Write};
use std::sync::{Arc, Mutex};
use std::thread;

use agent_runtime::adapters::aws::{AwsAdapter, AwsCloud, AwsSettings, SdkCloud};
use agent_runtime::control::{
    decode_control, encode_error, encode_report, encode_severed, listen, socket_path,
    ControlCommand,
};
use agent_runtime::mcp::ToolHost;
use agent_runtime::ParcaiDb;

fn main() {
    let settings = AwsSettings::from_env().expect("AWS_REGION, AWS_AMI, and AWS_HOSTED_ZONE_ID");
    let cloud = SdkCloud::from_env().expect("AWS credentials");
    let adapter = AwsAdapter::new(settings, cloud);
    let path = std::env::var("PARCAI_DB").unwrap_or_else(|_| {
        let dir = std::env::temp_dir().join(format!("mcp-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("db dir");
        dir.join("steps.db").display().to_string()
    });
    let database = std::path::PathBuf::from(&path);
    let log = ParcaiDb::open(&database).expect("step log");
    let runtime = Arc::new(Runtime::new(ToolHost::new(adapter, log)));
    let socket_runtime = Arc::clone(&runtime);
    let socket = socket_path(&database);
    thread::spawn(move || {
        listen(&socket, move |line| socket_runtime.control(&line));
    });

    let stdin = io::stdin();
    let mut stdout = io::stdout();
    for line in stdin.lock().lines() {
        let line = line.expect("stdin");
        if let Some(response) = runtime.host.lock().expect("host").handle(&line) {
            writeln!(stdout, "{response}").expect("stdout");
            stdout.flush().expect("stdout");
        }
    }
    // Parcai closed stdin. An unwind on the socket holds this lock until it finishes.
    drop(runtime.host.lock());
}

struct Runtime<C: AwsCloud> {
    host: Mutex<ToolHost<C>>,
}

impl<C: AwsCloud + Send + 'static> Runtime<C> {
    fn new(host: ToolHost<C>) -> Self {
        Self {
            host: Mutex::new(host),
        }
    }

    fn control(self: &Arc<Self>, line: &str) -> String {
        let command = match decode_control(line) {
            Ok(command) => command,
            Err(error) => return encode_error(&error),
        };
        match command {
            ControlCommand::Unwind {
                filament_id,
                request,
            } => {
                let mut host = self.host.lock().expect("host");
                match host.unwind(filament_id, request) {
                    Ok(report) => encode_report(&report),
                    Err(error) => encode_error(&format!("{error:?}")),
                }
            }
            ControlCommand::Sever { filament_id } => {
                let mut host = self.host.lock().expect("host");
                if !host.knows(filament_id) {
                    return encode_error("filament_id is not in this step log");
                }
                match host.sever(filament_id) {
                    Ok(()) => encode_severed(),
                    Err(error) => encode_error(&error),
                }
            }
        }
    }
}
